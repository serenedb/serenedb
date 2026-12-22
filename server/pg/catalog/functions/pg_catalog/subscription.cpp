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

#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/function/table/listing_function.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/pg_lsn.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

#include "catalog/catalog.h"
#include "pg/catalog/functions/functions.h"
#include "pg/catalog/utils/lookup.h"
#include "replication/subscription_engine.h"

using irs::pg::OID;

namespace sdb::pg {
namespace {

using Engine = replication::SubscriptionEngine;

struct Worker {
  duckdb::idx_t subid;
  Engine::SubRuntime runtime;
};

struct SubscriptionStats {
  int64_t subid;
  Engine::SubStats stats;
};

std::optional<duckdb::timestamp_tz_t> Time(int64_t micros) {
  return micros == 0 ? std::nullopt
                     : std::optional{duckdb::timestamp_tz_t{micros}};
}

constexpr std::tuple kWorkerColumns{
  duckdb::Col{"subid", &Worker::subid, OID},
  duckdb::Col{"relid", [](auto&) { return std::optional<int64_t>{}; }, OID},
  duckdb::Col{
    "pid",
    [](auto& row) { return static_cast<int32_t>(row.subid & 0x7FFFFFFF); }},
  duckdb::Col{"leader_pid", [](auto&) { return std::optional<int32_t>{}; }},
  duckdb::Col{
    "received_lsn",
    [](auto& row) { return irs::pg::FormatLsn(row.runtime.received_lsn); }},
  duckdb::Col{"last_msg_send_time",
              [](auto& row) { return Time(row.runtime.last_send_time); }},
  duckdb::Col{"last_msg_receipt_time",
              [](auto& row) { return Time(row.runtime.last_receipt_time); }},
  duckdb::Col{
    "latest_end_lsn",
    [](auto& row) { return irs::pg::FormatLsn(row.runtime.flushed_lsn); }},
  duckdb::Col{"latest_end_time",
              [](auto& row) { return Time(row.runtime.latest_end_time); }},
  duckdb::Col{"worker_type", [](auto&) { return "apply"; }},
};

void LoadWorkers(duckdb::ClientContext& context, duckdb::DataChunk& input,
                 std::vector<Worker>& rows) {
  auto* engine = Engine::gInstance;
  const auto database = catalog::DefaultSereneDBCatalog(context);
  if (!engine || !database) {
    return;
  }
  const auto runtime =
    engine->RuntimeSnapshot(database->GetName().GetIdentifierName());
  const auto subids = input.data[0].Values<int64_t>();
  for (duckdb::idx_t row = 0; row < input.size(); ++row) {
    const auto subid = subids[row];
    if (!subid.IsValid()) {
      irs::containers::ReserveMore(rows, runtime.size());
      for (const auto& [id, worker] : runtime) {
        rows.emplace_back(Worker{.subid = id, .runtime = worker});
      }
      continue;
    }
    const auto it = runtime.find(static_cast<duckdb::idx_t>(subid.GetValue()));
    if (it != runtime.end()) {
      rows.emplace_back(Worker{.subid = it->first, .runtime = it->second});
    }
  }
}

template<auto Counter>
constexpr auto kCounter = [](const std::optional<SubscriptionStats>& row) {
  return row ? std::optional{row->stats.*Counter} : std::nullopt;
};

constexpr auto kNoConflicts = [](const std::optional<SubscriptionStats>& row) {
  return row ? std::optional{int64_t{0}} : std::nullopt;
};

constexpr std::tuple kStatsColumns{
  duckdb::Col{
    "subid",
    [](auto& row) { return row ? std::optional{row->subid} : std::nullopt; },
    OID},
  duckdb::Col{"apply_error_count",
              kCounter<&Engine::SubStats::apply_error_count>},
  duckdb::Col{"sync_error_count",
              kCounter<&Engine::SubStats::sync_error_count>},
  duckdb::Col{"confl_insert_exists",
              kCounter<&Engine::SubStats::insert_exists>},
  duckdb::Col{"confl_update_origin_differs", kNoConflicts},
  duckdb::Col{"confl_update_exists",
              kCounter<&Engine::SubStats::update_exists>},
  duckdb::Col{"confl_update_missing",
              kCounter<&Engine::SubStats::update_missing>},
  duckdb::Col{"confl_delete_origin_differs", kNoConflicts},
  duckdb::Col{"confl_delete_missing",
              kCounter<&Engine::SubStats::delete_missing>},
  duckdb::Col{"confl_multiple_unique_conflicts",
              kCounter<&Engine::SubStats::multiple_unique_conflicts>},
  duckdb::Col{"stats_reset",
              [](auto& row) {
                return row ? Time(row->stats.stats_reset) : std::nullopt;
              }},
};

void LoadStats(duckdb::ClientContext&, duckdb::DataChunk& input,
               std::vector<std::optional<SubscriptionStats>>& rows) {
  irs::containers::FlatHashMap<duckdb::idx_t, Engine::SubStats> stats;
  if (auto* engine = Engine::gInstance) {
    stats = engine->Stats();
  }
  const auto subids = input.data[0].Values<int64_t>();
  for (duckdb::idx_t row = 0; row < input.size(); ++row) {
    const auto subid = subids[row];
    if (!subid.IsValid()) {
      rows.emplace_back();
      continue;
    }
    const auto it = stats.find(static_cast<duckdb::idx_t>(subid.GetValue()));
    rows.emplace_back(SubscriptionStats{
      .subid = subid.GetValue(),
      .stats = it == stats.end() ? Engine::SubStats{} : it->second});
  }
}

constexpr std::tuple kOriginColumns{
  duckdb::Col{"local_id", &ReplicationOrigin::id, OID},
  duckdb::Col{"external_id", &ReplicationOrigin::name},
  duckdb::Col{
    "remote_lsn",
    [](auto& origin) { return irs::pg::FormatLsn(origin.remote_lsn); }},
  duckdb::Col{"local_lsn", [](auto&) { return irs::pg::FormatLsn(0); }},
};

duckdb::ListedRows<ReplicationOrigin> ListOrigins(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput&) {
  return ReplicationOrigins(context);
}

}  // namespace

void RegisterSubscriptionFunctions(duckdb::BuiltinFunctions& loader) {
  const std::string_view pg_catalog = irs::StaticStrings::kPgCatalogSchema;
  RegisterTable(
    loader, pg_catalog,
    duckdb::LateralListingFunction<kWorkerColumns, Worker, LoadWorkers>(
      "pg_stat_get_subscription", {OID()}));
  RegisterTable(
    loader, pg_catalog,
    duckdb::LateralListingFunction<kStatsColumns,
                                   std::optional<SubscriptionStats>, LoadStats>(
      "pg_stat_get_subscription_stats", {OID()}));
  auto origin_status = duckdb::ListingFunction<kOriginColumns, ListOrigins>(
    "pg_show_replication_origin_status");
  origin_status.required_capability = duckdb::RoleCapability::Superuser;
  RegisterTable(loader, pg_catalog, std::move(origin_status));
}

}  // namespace sdb::pg
