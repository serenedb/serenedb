////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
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
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "index/merge/support/parallel_merge.hpp"

#include <absl/container/flat_hash_map.h>
#include <absl/synchronization/mutex.h>

#include <duckdb/common/fault_points.hpp>
#include <duckdb/main/client_config.hpp>
#include <iresearch/index/merge/merge_work.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <utility>

namespace tests::merge {
namespace {

bool ArmShuffle(bool shuffled) {
#ifdef SDB_FAULT_INJECTION
  return shuffled && duckdb::FaultPoints::Arm("irs::ExecuteMerge::Shuffle");
#else
  return false;
#endif
}

void DisarmShuffle() {
#ifdef SDB_FAULT_INJECTION
  duckdb::FaultPoints::Disarm("irs::ExecuteMerge::Shuffle");
#endif
}

}  // namespace

MergeSession::MergeSession(size_t threads)
  : _connection{irs::DuckDBEngine::Instance().instance()} {
  duckdb::ClientConfig::GetConfig(*_connection.context).threads = threads;
}

ShuffledUnits::ShuffledUnits(bool shuffled) : _armed{ArmShuffle(shuffled)} {}

ShuffledUnits::~ShuffledUnits() {
  if (_armed) {
    DisarmShuffle();
  }
}

duckdb::shared_ptr<duckdb::DedicatedPool> NewMergePool(size_t threads) {
  return duckdb::TaskScheduler::GetScheduler(
           irs::DuckDBEngine::Instance().instance())
    .CreateDedicatedPool(threads);
}

duckdb::shared_ptr<duckdb::DedicatedPool> MergePool(size_t threads) {
  static absl::Mutex mutex;
  static absl::flat_hash_map<size_t, duckdb::shared_ptr<duckdb::DedicatedPool>>
    pools;
  absl::MutexLock lock{&mutex};
  auto& pool = pools[threads];
  if (!pool) {
    pool = NewMergePool(threads);
  }
  return pool;
}

irs::MergeWorkers PoolWorkers(size_t pool_threads, size_t threads) {
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(
    irs::DuckDBEngine::Instance().instance());
  return {
    .scheduler = scheduler,
    .account = scheduler.CreateAccount(MergePool(pool_threads)),
    .threads = threads,
  };
}

bool RunSteps(irs::MergeItem& item, const irs::MergeProgress& progress) {
  do {
    if (!progress()) {
      return false;
    }
  } while (item.Step());
  return true;
}

bool RunPrep(irs::MergePlan& plan) {
  irs::PrepWork work{plan.PrepUnits()};
  while (const auto unit = work.Pick()) {
    work.Start(*unit);
    const auto item = plan.StartPrepUnit(*unit);
    while (item->Step()) {
    }
    if (item->Failed()) {
      return false;
    }
    work.Finish(*unit);
  }
  return work.Done() && plan.Planned();
}

bool PreparePlan(irs::MergePlan& plan,
                 duckdb::shared_ptr<duckdb::DedicatedPool> pool) {
  return plan.Prepare(std::move(pool)) && RunPrep(plan);
}

bool PreparePlan(irs::MergePlan& plan, irs::MergeWorkers workers) {
  return plan.Prepare(std::move(workers)) && RunPrep(plan);
}

bool OrderKeys(irs::KeyOrder& order, size_t partitions,
               const irs::MergeProgress& progress) {
  order.Begin(partitions);
  for (size_t phase = 0; phase != order.Phases().size(); ++phase) {
    for (size_t index = 0; index != order.Phases()[phase].items; ++index) {
      const auto item = order.StartItem(phase, index);
      if (item && !RunSteps(*item, progress)) {
        return false;
      }
    }
  }
  return true;
}

}  // namespace tests::merge
