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

#include "server/storage/log/wal_recovery.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>
#include <absl/time/time.h>

#include <atomic>
#include <chrono>
#include <string>
#include <utility>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/app/async_runtime.hpp"
#include "server/app/lifecycle.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/engine.hpp"

namespace sdb::search {
namespace {

struct FinishReplayTask final : duckdb::BaseExecutorTask {
  FinishReplayTask(duckdb::TaskExecutor& executor,
                   absl::AnyInvocable<void()> finish)
    : BaseExecutorTask{executor}, finish{std::move(finish)} {}

  void ExecuteTask() final { finish(); }

  std::string TaskType() const final { return "SearchFinishReplay"; }

  absl::AnyInvocable<void()> finish;
};

bool Stopping() noexcept {
  return lifecycle::IsStopping() || irs::AsyncRuntime::Get().IsStopping();
}

}  // namespace

std::vector<std::shared_ptr<Store>> StoresOf(
  const catalog::CatalogVersion& version) {
  std::vector<std::shared_ptr<Store>> stores;
  version.ForEach([&](const catalog::ObjectPtr& object) {
    if (const auto kind = object->header.kind;
        object->running &&
        (kind == catalog::Kind::Table || kind == catalog::Kind::Index)) {
      stores.push_back(std::static_pointer_cast<Store>(object->running));
    }
  });
  return stores;
}

void PreloadLocalSegments(std::span<const std::shared_ptr<Store>> stores) {
  SDB_IF_FAILURE("search_preload_skipped") { return; }
  std::vector<std::shared_ptr<const StoreVersion>> versions;
  for (const auto& store : stores) {
    if (auto version = store->PreloadState()) {
      versions.push_back(std::move(version));
    }
  }
  if (versions.empty()) {
    return;
  }
  irs::AsyncRuntime::Get()
    .Run([versions = std::move(versions)] {
      const auto begin = std::chrono::steady_clock::now();
      std::vector<const irs::Segment*> segments;
      for (const auto& version : versions) {
        irs::containers::ReserveMore(segments, version->Segments().size());
        for (const auto& segment : version->Segments()) {
          segments.push_back(&segment.Base());
        }
      }
      irs::ParallelFor(irs::IoWorkers(), segments.size(), [&](size_t i) {
        if (Stopping()) {
          return;
        }
        const auto& segment = *segments[i];
        try {
          segment.Reader();
        } catch (const std::exception& e) {
          SDB_WARN(SEARCH, "segment ", segment.Id(),
                   ": opening its files after startup failed: ",
                   duckdb::ErrorData{e}.RawMessage());
        }
      });
      for (const auto& version : versions) {
        if (Stopping()) {
          return;
        }
        try {
          version->LoadStats();
        } catch (const std::exception& e) {
          SDB_WARN(SEARCH, "loading statistics after startup failed: ",
                   duckdb::ErrorData{e}.RawMessage());
        }
      }
      SDB_INFO(SEARCH, "opened ", segments.size(), " segment(s) of ",
               versions.size(), " table(s) after startup in ",
               absl::FormatDuration(
                 absl::FromChrono(std::chrono::steady_clock::now() - begin)));
    })
    .Detach();
}

bool RecoverSearchStorages(duckdb::ClientContext& context,
                           std::span<const std::shared_ptr<Store>> tables) {
  const auto begin = std::chrono::steady_clock::now();
  auto& scheduler = irs::Runtime::Get().Scheduler();
  {
    auto& connection = ConnectionContext::Get(context);
    connection.replays_rows = true;
    const absl::Cleanup replayed = [&] { connection.replays_rows = false; };
    duckdb::TaskExecutor replays{scheduler};
    for (const auto& table : tables) {
      table->ScheduleRecovery(context, replays);
    }
    replays.WorkOnTasks();
  }
  duckdb::TaskExecutor executor{scheduler};
  std::atomic_size_t replayed_tables{0};
  std::atomic_bool cleaned{true};
  for (const auto& table : tables) {
    executor.ScheduleTask(std::make_unique<FinishReplayTask>(
      executor, [&replayed_tables, &cleaned, table] {
        if (table->FinishReplay()) {
          replayed_tables.fetch_add(1, std::memory_order_relaxed);
        }
        if (table->IsBroken()) {
          cleaned.store(false, std::memory_order_relaxed);
          return;
        }
        if (const auto status = table->CleanupUnsafe().res; !status.ok()) {
          cleaned.store(false, std::memory_order_relaxed);
          SDB_WARN(SEARCH, "cleanup of table '", table->GetId(),
                   "' after WAL replay failed: ", status.message());
        }
      }));
  }
  executor.WorkOnTasks();
  if (!tables.empty()) {
    const auto duration =
      absl::FromChrono(std::chrono::steady_clock::now() - begin);
    SDB_INFO(SEARCH, "recovery: replayed the WAL into ",
             replayed_tables.load(std::memory_order_relaxed), " of ",
             tables.size(), " table(s) in ", absl::FormatDuration(duration));
  }
  return cleaned.load(std::memory_order_relaxed);
}

std::vector<TableSnapshot> CaptureSnapshot(const catalog::CommittedView& view) {
  auto stores = StoresOf(view.Catalog());
  SDB_PARK_ONCE_ON_FAILURE("capture_snapshot_listed");
  std::vector<TableSnapshot> tables;
  tables.reserve(stores.size());
  for (auto& store : stores) {
    auto state = store->VersionAt(view.Snapshot(), view.Walks()).state;
    tables.push_back({.store = std::move(store), .state = std::move(state)});
  }
  return tables;
}

std::vector<uint64_t> SnapshotFileIds(std::span<const TableSnapshot> tables) {
  std::vector<uint64_t> ids;
  for (const auto& [store, state] : tables) {
    for (const auto& entry : state->entries) {
      if (entry->Piece()) {
        continue;
      }
      const auto& files = entry->segment->Files();
      irs::ForEachSetBit(files.kinds,
                         [&](uint32_t bit) { ids.push_back(files.ids[bit]); });
    }
  }
  absl::c_sort(ids);
  ids.erase(std::ranges::unique(ids).begin(), ids.end());
  return ids;
}

std::vector<catalog::RecordBuffer> SnapshotRecords(
  std::span<const TableSnapshot> tables, duckdb::ClientContext* context) {
  const auto records = [&](irs::Parallel parallel) {
    std::vector<catalog::RecordBuffer> out;
    out.reserve(tables.size());
    for (const auto& [store, state] : tables) {
      if (auto record = store->SnapshotRecord(*state, parallel)) {
        out.push_back(std::move(*record));
      }
    }
    return out;
  };
  if (context) {
    return records(irs::On(*context));
  }
  auto& engine = GetSearchEngine();
  return records([&engine](size_t count, absl::FunctionRef<void(size_t)> body) {
    engine.ParallelSnapshot(count, body);
  });
}

}  // namespace sdb::search
