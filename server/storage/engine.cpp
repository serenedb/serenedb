////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/storage/engine.hpp"

#include <absl/strings/escaping.h>

#include <algorithm>
#include "iresearch/analysis/classification_tokenizer.hpp"
#include "iresearch/analysis/keyword_tokenizer.hpp"
#include "iresearch/analysis/nearest_neighbors_tokenizer.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "server/session/client_config.hpp"
#include "server/database/config.hpp"
#include "server/session/settings/settings.hpp"
#include "server/database/runtime.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/static_strings.hpp"
#include <utility>

#include "server/catalog/store/catalog.hpp"
#include "server/catalog/entry/inverted_index.hpp"
#include "server/catalog/store/transaction.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/config.hpp"
#include "server/session/settings/config_variable_names.hpp"
#include "server/storage/store.hpp"
#include "server/storage/task.hpp"
#include "server/storage/wal_recovery.hpp"
#include "server/app/lifecycle.hpp"

namespace sdb::search {
namespace {

size_t FlushBuildWorkers() noexcept {
  return static_cast<size_t>(std::clamp<int64_t>(
    static_cast<int64_t>(irs::CountLogicalCores()) / 4 - 1, 1, 16));
}

}  // namespace

const irs::Workers& BuildWorkers() { return GetSearchEngine().BuildWorkers(); }

irs::Workers QueryWorkers(duckdb::ClientContext& context) {
  return {
    .scheduler = &duckdb::TaskScheduler::GetScheduler(context),
    .account = context.GetSchedulerAccount(),
    .width = static_cast<size_t>(duckdb::TaskScheduler::QueryThreads(context)),
  };
}

SearchEngine::SearchEngine(irs::Runtime& runtime)
  : _runtime{runtime},
    _build_workers{
      .scheduler =
        &duckdb::TaskScheduler::GetScheduler(irs::Runtime::Get().Db()),
      .account = runtime.Background().Account(),
      .queue = duckdb::TaskSchedulerType::ASYNC,
      .width = FlushBuildWorkers(),
    },
    _merge_account{_build_workers.scheduler->CreateAccount(
      duckdb::SchedulerClass::FOREGROUND)} {
  if (gInstance == nullptr) {
    gInstance = this;
  }
}

MergeWorkers SearchEngine::BackgroundMerges() const {
  const auto threads =
    GetGlobalSetting(duckdb::DBConfig::GetConfig(irs::Runtime::Get().Db()),
                     kCompactionThreadsSetting)
      .GetValue<uint32_t>();
  return {
    .account = _merge_account,
    .threads =
      threads != 0
        ? threads
        : std::max<size_t>(1, _build_workers.scheduler->NumberOfThreads() / 2),
  };
}

MergeWorkers MergeWorkersOf(duckdb::ClientContext& context) {
  return {
    .account = context.GetSchedulerAccount(),
    .threads = duckdb::TaskScheduler::QueryThreads(context),
  };
}

MergeContexts::Lease::Lease(MergeContexts& pool, const MergeWorkers& workers)
  : _pool{pool} {
  {
    absl::MutexLock lock{&pool._mutex};
    if (!pool._idle.empty()) {
      _idle = std::move(pool._idle.back());
      pool._idle.pop_back();
    }
  }
  if (!_idle.connection) {
    _idle.connection = MakeConnection(
      irs::Runtime::Get().Db(),
      {.user = irs::StaticStrings::kDefaultUser, .role = pg::kRootUser});
    auto& context = *_idle.connection->context;
    duckdb::Settings::Set<duckdb::MaxExecutionTimeSetting>(
      context, duckdb::SetScope::SESSION, duckdb::Value::BIGINT(0));
    _idle.account = context.GetSchedulerAccount();
  }
  auto& context = **this;
  context.ClearInterrupt();
  context.SetSchedulerAccount(workers.account);
  duckdb::ClientConfig::GetConfig(context).threads = workers.threads;
}

MergeContexts::Lease::~Lease() {
  auto& context = **this;
  context.SetSchedulerAccount(_idle.account);
  duckdb::ClientConfig::GetConfig(context).threads.SetInvalid();
  absl::MutexLock lock{&_pool._mutex};
  if (!_pool._closed) {
    _pool._idle.push_back(std::move(_idle));
  }
}

void MergeContexts::Close() {
  std::vector<Idle> idle;
  absl::MutexLock lock{&_mutex};
  _closed = true;
  idle.swap(_idle);
}

void SearchEngine::ParallelSnapshot(size_t count,
                                    absl::FunctionRef<void(size_t)> body) {
  irs::ParallelFor(BackgroundWorkers(BackgroundMerges().threads), count, body);
}

bool SearchEngine::EnterMerge() {
  absl::MutexLock lock{&_merging_mutex};
  if (_merging_closed) {
    return false;
  }
  ++_merging;
  return true;
}

void SearchEngine::LeaveMerge() noexcept {
  absl::MutexLock lock{&_merging_mutex};
  SDB_ASSERT(_merging != 0);
  --_merging;
}

void SearchEngine::Start() {
  _loops.Consume(MaintenanceLoop());
  StartSearchStorageTasks();
  catalog::Transactions::Get().SettleLog();
  SDB_IF_FAILURE("search_start_throws") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
}

bool SearchEngine::IsStopping() const noexcept { return _runtime.IsStopping(); }

void SearchEngine::Stop() {
  _loops.Done();
  _loops.Wait();
  {
    absl::MutexLock lock{&_merging_mutex};
    _merging_closed = true;
    const auto idle = [this]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_merging_mutex) {
      return _merging == 0;
    };
    _merging_mutex.Await(absl::Condition(&idle));
  }
  _merges.Close();
}

void SearchEngine::StartTasks(const std::shared_ptr<Store>& store) {
  if (IsStopping()) {
    return;
  }
  AddMaintenanceTarget(store);
}

}  // namespace sdb::search
