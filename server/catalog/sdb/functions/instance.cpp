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

#include <functional>
#include <limits>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/system/build_info.hpp"
#include "iresearch/utils/system/driver_loader.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/function/table/listing_function.hpp"
#include "server/optimizer/type.hpp"
#include "server/parser/parser.hpp"
#include "server/session/profiler/metric_info.hpp"

namespace duckdb {
namespace {

template<const auto& kColumns, auto List>
TableFunction SuperuserListing(Identifier name) {
  auto function = ListingFunction<kColumns, List>(std::move(name));
  function.required_capability = RoleCapability::Superuser;
  return function;
}

constexpr std::tuple kMetricColumns{
  Col{"metric_name", &MetricInfo::name},
  Col{"metric_type", &MetricInfo::metric_type},
  Col{"description", &MetricInfo::description},
  Col{"unit", &MetricInfo::unit},
};

ListedRows<MetricInfo> ListMetrics(ClientContext&, TableFunctionInitInput&) {
  return AllMetrics();
}

int64_t ReportedBytes(idx_t bytes) {
  return bytes > static_cast<idx_t>(std::numeric_limits<int64_t>::max())
           ? 0
           : static_cast<int64_t>(bytes);
}

constexpr std::tuple kMemoryColumns{
  Col{"tag", [](const auto& row) { return magic_enum::enum_name(row.tag); }},
  Col{"memory_usage_bytes",
      [](const auto& row) { return ReportedBytes(row.size); }},
  Col{"temporary_storage_bytes",
      [](const auto& row) { return ReportedBytes(row.evicted_data); }},
};

ListedRows<MemoryInformation> ListMemory(ClientContext& context,
                                         TableFunctionInitInput&) {
  return BufferManager::GetBufferManager(context).GetMemoryUsageInfo();
}

constexpr std::tuple kEvictionQueueColumns{
  Col{"queue_index", &EvictionQueueInformation::queue_index},
  Col{"queue_type", &EvictionQueueInformation::queue_type},
  Col{"approximate_size", &EvictionQueueInformation::approximate_size},
  Col{"total_insertions", &EvictionQueueInformation::total_insertions},
};

ListedRows<EvictionQueueInformation> ListEvictionQueues(
  ClientContext&, TableFunctionInitInput&) {
  return BufferPool::Get().GetEvictionQueueInfo();
}

constexpr std::tuple kTemporaryFileColumns{
  Col{"path", &TemporaryFileInformation::path},
  Col{"size", &TemporaryFileInformation::size},
};

ListedRows<TemporaryFileInformation> ListTemporaryFiles(
  ClientContext& context, TableFunctionInitInput&) {
  return BufferManager::GetBufferManager(context).GetTemporaryFiles();
}

constexpr std::tuple kFileCacheColumns{
  Col{"path", &CachedFileInformation::path},
  Col{"nr_bytes", &CachedFileInformation::nr_bytes},
  Col{"location", &CachedFileInformation::location},
  Col{"loaded", &CachedFileInformation::loaded},
  Col{"spilled", &CachedFileInformation::spilled},
};

ListedRows<CachedFileInformation> ListFileCache(ClientContext& context,
                                                TableFunctionInitInput&) {
  return ExternalFileCache::Get(context).GetCachedFileInformation();
}

constexpr std::tuple kDriverColumns{
  Col{"driver_name", &irs::DriverStatus::name},
  Col{"path", &irs::DriverStatus::path},
  Col{"version", &irs::DriverStatus::version},
  Col{"initialized", &irs::DriverStatus::initialized},
};

ListedRows<irs::DriverStatus> ListDrivers(ClientContext&,
                                          TableFunctionInitInput&) {
  return irs::LoadedDrivers();
}

constexpr std::tuple kKeywordColumns{
  Col{"keyword_name", &ParserKeyword::name},
  Col{"keyword_category", &ParserKeyword::category},
};

ListedRows<ParserKeyword> ListKeywords(ClientContext&,
                                       TableFunctionInitInput&) {
  return Parser::KeywordList();
}

constexpr std::tuple kOptimizerColumns{
  Col{"name", std::identity{}},
};

ListedRows<std::string> ListOptimizers(ClientContext&,
                                       TableFunctionInitInput&) {
  return ListAllOptimizers();
}

constexpr std::tuple kUserAgentColumns{
  Col{"user_agent",
      [](ClientContext& context, const auto&) {
        return RuntimeConfig::GetConfig(context).UserAgent();
      }},
};

constexpr std::tuple kVersionColumns{
  Col{"library_version", [](const auto&) { return irs::build::Version(); }},
  Col{"source_id", [](const auto&) { return irs::build::Commit(); }},
  Col{"codename",
      [](const auto&) { return std::optional<std::string_view>{}; }},
};

constexpr std::tuple kPlatformColumns{
  Col{"platform", [](const auto&) { return irs::build::Platform(); }},
};

}  // namespace

TableFunction SdbAvailableMetrics() {
  return ListingFunction<kMetricColumns, ListMetrics>("sdb_available_metrics");
}

TableFunction SdbMemory() {
  return ListingFunction<kMemoryColumns, ListMemory>("sdb_memory");
}

TableFunction SdbEvictionQueues() {
  return ListingFunction<kEvictionQueueColumns, ListEvictionQueues>(
    "sdb_eviction_queues");
}

TableFunction SdbTemporaryFiles() {
  return SuperuserListing<kTemporaryFileColumns, ListTemporaryFiles>(
    "sdb_temporary_files");
}

TableFunction SdbExternalFileCache() {
  return SuperuserListing<kFileCacheColumns, ListFileCache>(
    "sdb_external_file_cache");
}

TableFunction SdbLoadedDrivers() {
  return SuperuserListing<kDriverColumns, ListDrivers>("sdb_loaded_drivers");
}

TableFunction SdbKeywords() {
  return ListingFunction<kKeywordColumns, ListKeywords>("sdb_keywords");
}

TableFunction SdbOptimizers() {
  return ListingFunction<kOptimizerColumns, ListOptimizers>("sdb_optimizers");
}

TableFunction PragmaUserAgent() {
  return ListingFunction<kUserAgentColumns, ListOneRow>("pragma_user_agent");
}

TableFunction PragmaVersion() {
  return ListingFunction<kVersionColumns, ListOneRow>("pragma_version");
}

TableFunction PragmaPlatform() {
  return ListingFunction<kPlatformColumns, ListOneRow>("pragma_platform");
}

}  // namespace duckdb
