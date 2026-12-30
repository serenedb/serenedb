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

#include "server/app/metrics.hpp"

#include <string_view>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/runtime/files.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/catalog/log/log.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/transactions.hpp"
#include "server/storage/backup/pins.hpp"
#include "server/storage/store.hpp"
#include "server/storage/store_stats.hpp"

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
  {"index_size", &StoreStats::indexSize,
   "size of the files backing the index, in bytes"},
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

SystemRows<Metric> LoadMetrics(duckdb::ClientContext&) {
  std::vector<Metric> rows;
  rows.reserve(metrics::kGaugeCount + 15);
  for (size_t i = 0; i < metrics::kGaugeCount; ++i) {
    const auto gauge = static_cast<metrics::Gauge>(i);
    rows.emplace_back(metrics::Name(gauge), metrics::Get(gauge),
                      metrics::Description(gauge));
  }
  const auto add = [&](std::string_view metric, uint64_t value,
                       std::string_view description) {
    rows.emplace_back(metric, static_cast<int64_t>(value), description);
  };
  const auto* log = catalog::Transactions::Get().GetLog();
  add("catalog_wal_appended_bytes", log ? log->Appended() : 0,
      "bytes appended to the catalog wal since start");
  add("catalog_wal_size_on_disk", log ? log->Size() : 0,
      "current catalog wal file size in bytes");
  add("catalog_wal_since_snapshot_bytes", log ? log->End() - log->Covered() : 0,
      "bytes of the catalog wal written since its last snapshot, which a "
      "restart replays");
  const auto& pins = catalog::Pins::Get();
  add("files_since_snapshot_bytes", pins.PendingBytes() + pins.KeptBytes(),
      "bytes of the data and index files that commits wrote since the last wal "
      "snapshot, and of the replaced and dropped files kept because it names "
      "them; a merged file counts what the files it replaced counted");
  add("catalog_snapshot_bytes", log ? log->SnapshotBytes() : 0,
      "size of the last snapshot of the catalog wal in bytes");
  const auto stats = irs::Runtime::Get().FileCache().GetStatistics();
  add("external_file_cache_capacity_bytes",
      irs::Runtime::Get().Buffers().GetMaxMemory(),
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
  const auto uploads = duckdb::RuntimeFileSystem::GetPendingUploads();
  add("index_uploads_pending", uploads.files,
      "index files being written to an object store whose upload has not "
      "completed");
  add("index_upload_pending_bytes", uploads.bytes,
      "bytes written to index files on an object store whose upload has not "
      "completed");
  return rows;
}

constexpr catalog::Kind kWithStore[] = {catalog::Kind::Table,
                                        catalog::Kind::Index};

constexpr SystemIndex kStoreIndexes[] = {
  {kSdbMetricsSql["relation_id"], SystemLookup::Object},
};

struct StoreMetric {
  const IndexMetric& metric;
  const StoreStats& stats;
  catalog::Oid relation = 0;
};

class SdbMetrics final : public SystemTableScan<kSdbMetricsSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<Metric>{&LoadMetrics, {}, {}}, CatalogSource{
                                                 .scope = SystemScope::Schemas,
                                                 .kinds = kWithStore,
                                                 .indexes = kStoreIndexes,
                                               }};

  static constexpr auto kMetric = Shape<kSql, const Metric>(
    Col<"metric">(&Metric::metric), Col<"value">(&Metric::value),
    Col<"description">(&Metric::description));

  static constexpr auto kStoreMetric = Shape<kSql, const StoreMetric>(
    Col<"metric">([](const auto& row) { return row.metric.metric; }),
    Col<"value">([](const auto& row) { return row.stats.*row.metric.field; }),
    Col<"description">([](const auto& row) { return row.metric.description; }),
    Col<"relation_id">(&StoreMetric::relation));

  void Row(const Metric& metric) { Emit<kMetric>(metric); }

  template<typename D>
  void Row(const catalog::Object& object, const D&) {
    const auto relation = object.header.oid;
    if (!object.running || !Allows<"relation_id">(relation)) {
      return;
    }
    const auto stats = object.RunningAs<search::Store>().GetStats();
    for (const auto& metric : kIndexMetrics) {
      Emit<kStoreMetric>({metric, stats, relation});
    }
  }
};

}  // namespace

constinit const SystemTable gSdbMetrics = SystemTableOf<SdbMetrics>();

}  // namespace sdb::pg
