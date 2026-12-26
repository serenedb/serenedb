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

#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/database_file_opener.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <string_view>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "catalog/log.h"
#include "catalog/transaction.h"
#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/tables/tables.h"
#include "search/store.h"
#include "search/store_stats.h"
#include "server/utils/metrics.h"

namespace sdb::pg {
namespace {

constexpr SystemSqlColumn kSdbMetricsColumns[] = {
  {"metric", irs::pg::kText, 0, false, false, kCCollation, 0, SystemKey::None},
  {"value", irs::pg::kInt8, 0, false, false, 0, 0, SystemKey::None},
  {"description", irs::pg::kText, 0, false, false, kCCollation, 0,
   SystemKey::None},
  {"relation_id", irs::pg::kOid, 0, false, false, 0, 0, SystemKey::None},
};

constexpr SystemSql kSdbMetricsSql{.oid = kSdbMetricsTable,
                                   .schema = "pg_catalog",
                                   .name = "sdb_metrics",
                                   .relkind = 'r',
                                   .replident = 'n',
                                   .columns = kSdbMetricsColumns};

using search::StoreStats;

struct IndexMetric {
  std::string_view metric;
  uint64_t StoreStats::* field;
  std::string_view description;
};

constexpr IndexMetric kIndexMetrics[] = {
  {"num_docs", &StoreStats::numDocs,
   "documents in the index (including deleted)"},
  {"num_live_docs", &StoreStats::numLiveDocs, "live (non-deleted) documents"},
  {"num_buffered_docs", &StoreStats::numBufferedDocs,
   "documents held in memory, not yet written to a segment"},
  {"num_segments", &StoreStats::numSegments, "index segments"},
  {"num_files", &StoreStats::numFiles, "files backing the index"},
  {"index_size", &StoreStats::indexSize, "on-disk index size in bytes"},
  {"num_failed_cleanups", &StoreStats::numFailedCleanups,
   "failed cleanup operations"},
  {"num_failed_consolidations", &StoreStats::numFailedConsolidations,
   "failed consolidation operations"},
  {"avg_cleanup_time_ms", &StoreStats::avgCleanupTimeMs,
   "average time of the last few cleanups, in ms"},
  {"avg_consolidation_time_ms", &StoreStats::avgConsolidationTimeMs,
   "average time of the last few consolidations, in ms"},
};

struct Metric {
  std::string_view metric;
  int64_t value;
  std::string_view description;
};

SystemRows<Metric> LoadMetrics(SystemScan& scan) {
  std::vector<Metric> rows;
  rows.reserve(metrics::kGaugeCount);
  for (size_t i = 0; i < metrics::kGaugeCount; ++i) {
    const auto gauge = static_cast<metrics::Gauge>(i);
    rows.emplace_back(metrics::Name(gauge), metrics::Get(gauge),
                      metrics::Description(gauge));
  }
  const auto* log = catalog::Transactions::Get().GetLog();
  const auto covered = log ? log->Covered() : catalog::Log::Position{};
  const auto end = log ? log->End() : catalog::Log::Position{};
  rows.emplace_back("catalog_wal_appended_bytes",
                    log ? static_cast<int64_t>(log->Appended()) : 0,
                    "bytes appended to the catalog wal since start");
  rows.emplace_back("catalog_wal_size_on_disk",
                    log ? static_cast<int64_t>(log->Size()) : 0,
                    "current catalog wal file size in bytes");
  rows.emplace_back(
    "catalog_wal_since_snapshot_bytes",
    static_cast<int64_t>(end.lsn - covered.lsn),
    "bytes of the catalog wal written since its last snapshot, which a "
    "restart replays");
  rows.emplace_back("files_since_snapshot_bytes",
                    static_cast<int64_t>(end.file_bytes - covered.file_bytes),
                    "bytes of the data and index files added and dropped since "
                    "the last wal snapshot");
  rows.emplace_back("catalog_history_bytes",
                    log ? static_cast<int64_t>(log->HistoryBytes()) : 0,
                    "bytes of catalog changes the catalog wal snapshot keeps");
  const auto add = [&](std::string_view metric, uint64_t value,
                       std::string_view description) {
    rows.emplace_back(metric, static_cast<int64_t>(value), description);
  };
  auto& db = *scan.Context().db;
  const auto stats = db.GetExternalFileCache().GetStatistics();
  add("external_file_cache_capacity_bytes",
      duckdb::BufferManager::GetBufferManager(db).GetMaxMemory(),
      "memory the cache of remote and in-memory index files may use, in "
      "bytes");
  add("external_file_cache_used_bytes", stats.used,
      "memory the cache of remote and in-memory index files uses, in bytes");
  add("external_file_cache_misses", stats.misses,
      "block reads that went to storage since start");
  add("external_file_cache_fetches", stats.fetches,
      "storage reads that filled the cache since start");
  add("external_file_cache_fetched_bytes", stats.fetched_bytes,
      "bytes read from storage into the cache since start");
  add("external_file_cache_evictions", stats.evictions,
      "blocks evicted from memory since start");
  add("external_file_cache_spilled_blocks", stats.spilled,
      "evicted blocks written to the temporary directory since start");
  add("external_file_cache_spill_reads", stats.spill_reads,
      "blocks read back from the temporary directory since start");
  const auto uploads = duckdb::DatabaseFileSystem::GetPendingUploads();
  add("index_uploads_pending", uploads.files,
      "index files being written to an object store whose upload has not "
      "completed");
  add("index_upload_pending_bytes", uploads.bytes,
      "bytes written to index files on an object store whose upload has not "
      "completed");
  return rows;
}

constexpr duckdb::CatalogType kStoreTypes[] = {
  duckdb::CatalogType::INDEX_ENTRY, duckdb::CatalogType::TABLE_ENTRY};

constexpr SystemIndex kStoreIndexes[] = {
  {kSdbMetricsSql["relation_id"], SystemLookup::Object},
};

struct StoreMetric {
  const IndexMetric& metric;
  const StoreStats& stats;
  duckdb::idx_t relation;
};

class SdbMetrics final : public SystemTableScan<kSdbMetricsSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<Metric>{&LoadMetrics, {}, {}},
    CatalogSource{kStoreTypes, SystemSchemas::Skip, kStoreIndexes}};

  static constexpr auto kMetric = Shape<kSql, const Metric>(
    Col<"metric">(&Metric::metric), Col<"value">(&Metric::value),
    Col<"description">(&Metric::description));

  static constexpr auto kStoreMetric = Shape<kSql, const StoreMetric>(
    Col<"metric">([](const auto& row) { return row.metric.metric; }),
    Col<"value">([](const auto& row) { return row.stats.*row.metric.field; }),
    Col<"description">([](const auto& row) { return row.metric.description; }),
    Col<"relation_id">(&StoreMetric::relation));

  void Row(const Metric& metric) { Emit<kMetric>(metric); }

  void Row(const duckdb::IndexCatalogEntry& index) {
    if (!Allows<"relation_id">(index.oid) ||
        index.index_type != catalog::kInvertedIndexTypeName) {
      return;
    }
    if (const auto& storage =
          index.Cast<catalog::InvertedIndexEntry>().Storage()) {
      Store(storage->GetStats(), index.oid);
    }
  }

  void Row(const duckdb::TableCatalogEntry& table) {
    if (!Allows<"relation_id">(table.oid)) {
      return;
    }
    if (const auto* search =
          dynamic_cast<const catalog::SearchTableEntry*>(&table)) {
      Store(search->Storage()->GetStats(), table.oid);
    }
  }

 private:
  void Store(const StoreStats& stats, duckdb::idx_t relation) {
    for (const auto& metric : kIndexMetrics) {
      Emit<kStoreMetric>({metric, stats, relation});
    }
  }
};

}  // namespace

SystemTable gSdbMetrics = SystemTableOf<SdbMetrics>();

}  // namespace sdb::pg
