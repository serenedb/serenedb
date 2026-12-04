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
#include <iresearch/utils/compression.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "catalog/record.h"
#include "runtime/runtime.h"
#include "search/engine.h"
#include "search/log_entry.h"
#include "search/pending_version.h"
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

constexpr size_t kNoSource = std::numeric_limits<size_t>::max();

struct Chains {
  std::vector<size_t> order;
  std::vector<size_t> sources;
  std::vector<std::vector<const PendingVersion*>> versions;
};

Chains PlanChains(std::span<const TableSnapshot> tables) {
  const auto count = tables.size();
  Chains chains{
    .sources = std::vector<size_t>(count, kNoSource),
    .versions = std::vector<std::vector<const PendingVersion*>>(count),
  };
  irs::containers::FlatHashMap<const Store*, size_t> at;
  for (size_t i = 0; i != count; ++i) {
    at.emplace(tables[i].store.get(), i);
  }
  for (size_t i = 0; i != count; ++i) {
    const auto& origin = tables[i].origin;
    if (!origin) {
      continue;
    }
    const auto source = origin->Source();
    const auto it = source ? at.find(source.get()) : at.end();
    if (it == at.end() || it->second == i) {
      continue;
    }
    chains.sources[i] = it->second;
    auto& versions = chains.versions[it->second];
    if (!absl::c_linear_search(versions, origin.get())) {
      versions.push_back(origin.get());
    }
  }
  for (auto& versions : chains.versions) {
    absl::c_stable_sort(versions, [](const auto* lhs, const auto* rhs) {
      return lhs->StateTick() < rhs->StateTick();
    });
  }
  enum class Mark : uint8_t {
    None,
    OnPath,
    Placed,
  };
  std::vector<Mark> marks(count, Mark::None);
  std::vector<size_t> path;
  chains.order.reserve(count);
  for (size_t i = 0; i != count; ++i) {
    path.clear();
    auto j = i;
    for (; j != kNoSource && marks[j] == Mark::None; j = chains.sources[j]) {
      marks[j] = Mark::OnPath;
      path.push_back(j);
    }
    if (j != kNoSource && marks[j] == Mark::OnPath) {
      chains.sources[path.back()] = kNoSource;
    }
    for (const auto placed : std::views::reverse(path)) {
      marks[placed] = Mark::Placed;
      chains.order.push_back(placed);
    }
  }
  return chains;
}

struct ChainFork {
  const Store* source = nullptr;
  const StoreVersion* state = nullptr;
  uint64_t version = 0;
};

struct TableSections {
  std::vector<StoreDelta> sections;
  size_t chained = 0;
};

TableSections TableDeltas(const TableSnapshot& table, const ChainFork& fork,
                          std::span<const PendingVersion* const> versions) {
  const auto& store = *table.store;
  if (fork.version != 0) {
    if (auto deltas =
          store.SnapshotDeltas(fork.state, versions, *table.state)) {
      deltas->insert(deltas->begin(),
                     StoreDelta{
                       .fork_catalog = fork.source->GetDatabaseId(),
                       .fork_table = fork.source->GetId(),
                       .fork_version = fork.version,
                     });
      return {.sections = std::move(*deltas), .chained = versions.size()};
    }
  }
  if (auto deltas = store.SnapshotDeltas(nullptr, versions, *table.state)) {
    return {.sections = std::move(*deltas), .chained = versions.size()};
  }
  return {.sections = *store.SnapshotDeltas(nullptr, {}, *table.state)};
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
  RecoveryShares shares;
  std::vector<RecoveredFork> forks;
  for (const auto& table : tables) {
    const auto* replay = table->Replay();
    if (!replay || !replay->Origin()) {
      continue;
    }
    forks.push_back({.copy = table, .version = replay->Origin()});
    if (const auto* end = replay->SharedEnd()) {
      shares.cuts.insert(end);
    }
  }
  context.RunFunctionInTransaction([&] {
    duckdb::TaskExecutor replays{scheduler};
    for (auto& table : tables) {
      table->ScheduleRecovery(context, replays, shares);
    }
    for (auto& table : tables) {
      table->ScheduleInherited(context, replays, shares);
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
  RebuildVersions(tables, forks, shares);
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
      auto origin = store->Origin();
      if (origin && origin->Committed()) {
        origin.reset();
      }
      SDB_IF_FAILURE("search_snapshot_full_records") { origin.reset(); }
      tables.push_back({
        .store = std::move(store),
        .state = std::move(state),
        .origin = std::move(origin),
      });
    }
  }
  return tables;
}

std::vector<uint64_t> SnapshotSegments(std::span<const TableSnapshot> tables) {
  std::vector<uint64_t> segments;
  const auto add = [&](const StoreVersion& state) {
    for (const auto& entry : state.entries) {
      if (entry->Piece()) {
        continue;
      }
      const auto& files = entry->segment->Files();
      if ((files.kinds & irs::kColumnFiles) != 0) {
        segments.push_back(files.columns);
      }
      if ((files.kinds & irs::kIndexFiles) != 0) {
        segments.push_back(files.index);
      }
    }
  };
  for (const auto& table : tables) {
    add(*table.state);
    if (table.origin) {
      add(*table.origin->Forked());
    }
  }
  absl::c_sort(segments);
  segments.erase(std::ranges::unique(segments).begin(), segments.end());
  return segments;
}

std::vector<catalog::RecordBuffer> SnapshotRecords(
  std::span<const TableSnapshot> tables, duckdb::ClientContext* context) {
  const auto records = [&](irs::Parallel parallel) {
    const auto chains = PlanChains(tables);
    irs::containers::FlatHashMap<const PendingVersion*, uint64_t> written;
    std::vector<catalog::RecordBuffer> out;
    out.reserve(tables.size());
    for (const auto i : chains.order) {
      const auto& table = tables[i];
      const auto& versions = chains.versions[i];
      ChainFork fork;
      if (const auto source = chains.sources[i]; source != kNoSource) {
        if (const auto it = written.find(table.origin.get());
            it != written.end()) {
          fork = {
            .source = tables[source].store.get(),
            .state = table.origin->Forked().get(),
            .version = it->second,
          };
        }
      }
      auto deltas = TableDeltas(table, fork, versions);
      for (size_t v = 0; v != deltas.chained; ++v) {
        written.emplace(versions[v], v + 1);
      }
      std::vector<catalog::SearchSection> sections;
      sections.reserve(deltas.sections.size());
      for (auto& delta : deltas.sections) {
        PackDelta(delta, irs::compression::kFrameBytes, parallel);
        sections.push_back({
          .catalog = table.store->GetDatabaseId(),
          .table = table.store->GetId(),
          .delta = &delta,
        });
      }
      out.push_back(catalog::SearchRecord(sections));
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
