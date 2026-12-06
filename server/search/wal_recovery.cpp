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

#include "search/wal_recovery.h"

#include <absl/algorithm/container.h>
#include <absl/functional/any_invocable.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <atomic>
#include <chrono>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/main/attached_database.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/parallel/task_executor.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "runtime/runtime.h"
#include "search/engine.h"
#include "search/store.h"
#include "search/task.h"
#include "server/utils/lifecycle.h"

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

std::vector<std::shared_ptr<Store>> DurableStores() {
  auto tables = LiveStores();
  for (const auto& db : catalog::SereneDBDatabases(duckdb::DatabaseManager::Get(
         irs::DuckDBEngine::Instance().instance()))) {
    auto& catalog = db->GetCatalog().Cast<catalog::SereneDBCatalog>();
    if (!catalog.Durable()) {
      continue;
    }
    catalog::ForEachSearchStorage(
      catalog,
      [&](catalog::SearchTableEntry& table) {
        tables.push_back(table.Storage());
      },
      [&](catalog::InvertedIndexEntry& index) {
        tables.push_back(index.Storage());
      });
  }
  absl::c_sort(tables);
  tables.erase(std::ranges::unique(tables).begin(), tables.end());
  return tables;
}

bool Stopping() noexcept {
  return lifecycle::IsStopping() || Runtime::Get().IsStopping();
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
  Runtime::Get()
    .Run([versions = std::move(versions)] {
      const auto begin = std::chrono::steady_clock::now();
      std::vector<const irs::Segment*> segments;
      for (const auto& version : versions) {
        for (const auto& segment : version->Segments()) {
          segments.push_back(&segment.Base());
        }
      }
      irs::ParallelFor(irs::IoWorkers(irs::DuckDBEngine::Instance().instance()),
                       2 * segments.size(), [&](size_t i) {
                         if (Stopping()) {
                           return;
                         }
                         const auto& segment = *segments[i / 2];
                         try {
                           if (i % 2 == 0) {
                             segment.Columns();
                           } else {
                             segment.Index();
                           }
                         } catch (const std::exception& e) {
                           SDB_WARN(
                             SEARCH, "segment ", segment.Id(),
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

}  // namespace

bool RecoverSearchStorages(
  duckdb::ClientContext& context,
  std::span<const duckdb::shared_ptr<duckdb::AttachedDatabase>> attached) {
  const auto begin = std::chrono::steady_clock::now();
  std::vector<std::shared_ptr<Store>> tables;
  for (const auto& db : attached) {
    catalog::ForEachSearchStorage(
      db->GetCatalog().Cast<catalog::SereneDBCatalog>(),
      [&](catalog::SearchTableEntry& table) {
        tables.push_back(table.Storage());
      },
      [&](catalog::InvertedIndexEntry& index) {
        tables.push_back(index.Storage());
      });
  }
  auto& db = irs::DuckDBEngine::Instance().instance();
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(db);
  context.RunFunctionInTransaction([&] {
    duckdb::TaskExecutor replays{scheduler};
    for (auto& table : tables) {
      table->ScheduleRecovery(context, replays);
    }
    replays.WorkOnTasks();
  });
  duckdb::TaskExecutor executor{scheduler};
  std::atomic_size_t replayed_tables{0};
  std::atomic_bool cleaned{true};
  for (auto& table : tables) {
    executor.ScheduleTask(duckdb::make_uniq<FinishReplayTask>(
      executor, [&replayed_tables, &cleaned, table] {
        if (table->FinishReplay()) {
          replayed_tables.fetch_add(1, std::memory_order_relaxed);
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
  PreloadLocalSegments(tables);
  return cleaned.load(std::memory_order_relaxed);
}

std::vector<TableSnapshot> CaptureSnapshot(const catalog::CommittedView& view) {
  auto& instance = irs::DuckDBEngine::Instance().instance();
  const auto at = view.Transaction(instance);
  auto& cluster = catalog::ClusterOf(instance);
  const auto databases =
    catalog::SereneDBDatabases(duckdb::DatabaseManager::Get(instance));
  irs::containers::FlatHashMap<duckdb::idx_t, catalog::SereneDBCatalog*>
    attached;
  for (const auto& db : databases) {
    attached.emplace(db->oid,
                     &db->GetCatalog().Cast<catalog::SereneDBCatalog>());
  }
  SDB_PARK_ONCE_ON_FAILURE("capture_snapshot_listed");
  std::vector<TableSnapshot> tables;
  for (auto& store : DurableStores()) {
    if (!cluster.Oids().Find(at, store->GetDatabaseId())) {
      continue;
    }
    if (const auto it = attached.find(store->GetDatabaseId());
        it != attached.end() && !it->second->Oids().Find(at, store->GetId())) {
      continue;
    }
    if (auto state = store->SnapshotState(view.Snapshot(), view.Walks())) {
      tables.push_back({.store = std::move(store), .state = std::move(state)});
    }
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
      ids.push_back(entry->Id());
      const auto* files = entry->segment->ListedFiles();
      if (!files) {
        continue;
      }
      if ((files->kinds & irs::kColumnFiles) != 0) {
        ids.push_back(files->columns);
      }
      if ((files->kinds & irs::kIndexFiles) != 0) {
        ids.push_back(files->index);
      }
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
      out.push_back(store->SnapshotRecord(*state, parallel));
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

void StartSearchStorageTasks() {
  for (const auto& db : catalog::SereneDBDatabases(duckdb::DatabaseManager::Get(
         irs::DuckDBEngine::Instance().instance()))) {
    catalog::ForEachSearchStorage(
      db->GetCatalog().Cast<catalog::SereneDBCatalog>(),
      [](catalog::SearchTableEntry& table) { table.Storage()->StartTasks(); },
      [](catalog::InvertedIndexEntry& index) {
        index.Storage()->StartTasks();
      });
  }
}

}  // namespace sdb::search
