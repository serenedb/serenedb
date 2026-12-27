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

#include <algorithm>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/version.hpp"
#include "server/function/table_function.hpp"
#include "server/replication/subscription_engine.hpp"
#include "server/session/connection_context.hpp"

using irs::pg::OID;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;
using sdb::replication::SubscriptionState;
using sdb::replication::SubscriptionStats;
using sdb::replication::WorkerStatus;

namespace sdb::pg {
namespace {

const SubscriptionState* FindSubscription(duckdb::ClientContext& context,
                                          int64_t oid) {
  if (!std::in_range<Oid>(oid)) {
    return nullptr;
  }
  const auto& object =
    ConnectionContext::Get(context).View().Stored().Find(static_cast<Oid>(oid));
  return object && object->header.kind == Kind::Subscription &&
             object->header.parent ==
               ConnectionContext::Get(context).Session().Place()
           ? &object->RunningAs<SubscriptionState>()
           : nullptr;
}

template<typename T>
void WriteUnlessZero(duckdb::VectorWriter<T>& writer, auto value) {
  if (value == 0) {
    writer.WriteNull();
  } else {
    writer.WriteValue(T{value});
  }
}

struct Worker {
  int64_t subid = 0;
  WorkerStatus status;
};

void LoadWorkers(duckdb::ClientContext& context, duckdb::DataChunk& input,
                 std::vector<Worker>& rows) {
  const auto add = [&](int64_t subid, const SubscriptionState& subscription) {
    if (const auto status = subscription.Worker()) {
      rows.emplace_back(subid, *status);
    }
  };
  for (const auto subid : input.data[0].Values<int64_t>()) {
    if (!subid.IsValid()) {
      ConnectionContext::Get(context).View().Stored().ForEachIn(
        ConnectionContext::Get(context).Session().Place(),
        NameSet::Subscriptions,
        [&](std::string_view, const ObjectPtr& subscription) {
          add(subscription->header.oid,
              subscription->RunningAs<SubscriptionState>());
        });
    } else if (const auto* subscription =
                 FindSubscription(context, subid.GetValue())) {
      add(subid.GetValue(), *subscription);
    }
  }
}

void WriteWorkers(std::span<const Worker> rows, duckdb::DataChunk& output) {
  const auto count = rows.size();
  auto subids = duckdb::FlatVector::Writer<int64_t>(output.data[0], count);
  auto relids = duckdb::FlatVector::Writer<int64_t>(output.data[1], count);
  auto pids = duckdb::FlatVector::Writer<int32_t>(output.data[2], count);
  auto leaders = duckdb::FlatVector::Writer<int32_t>(output.data[3], count);
  auto received = duckdb::FlatVector::Writer<uint64_t>(output.data[4], count);
  auto sent =
    duckdb::FlatVector::Writer<duckdb::timestamp_tz_t>(output.data[5], count);
  auto receipts =
    duckdb::FlatVector::Writer<duckdb::timestamp_tz_t>(output.data[6], count);
  auto ends = duckdb::FlatVector::Writer<uint64_t>(output.data[7], count);
  auto end_times =
    duckdb::FlatVector::Writer<duckdb::timestamp_tz_t>(output.data[8], count);
  auto types =
    duckdb::FlatVector::Writer<duckdb::string_t>(output.data[9], count);
  for (const auto& [subid, status] : rows) {
    subids.WriteValue(subid);
    relids.WriteNull();
    pids.WriteValue(static_cast<int32_t>(subid));
    leaders.WriteNull();
    WriteUnlessZero(received, status.received_lsn);
    WriteUnlessZero(sent, status.last_send_time);
    WriteUnlessZero(receipts, status.last_receipt_time);
    WriteUnlessZero(ends, status.confirmed_lsn);
    WriteUnlessZero(end_times, status.latest_end_time);
    types.WriteValue(duckdb::string_t{"apply"});
  }
}

std::unique_ptr<duckdb::FunctionData> BindWorkers(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  const duckdb::LogicalType int4{duckdb::LogicalType::INTEGER};
  const duckdb::LogicalType timestamptz{duckdb::LogicalType::TIMESTAMP_TZ};
  const auto lsn = irs::pg::PG_LSN();
  names = {"subid",
           "relid",
           "pid",
           "leader_pid",
           "received_lsn",
           "last_msg_send_time",
           "last_msg_receipt_time",
           "latest_end_lsn",
           "latest_end_time",
           "worker_type"};
  types = {
    OID(),       OID(),       int4, int4,        lsn,
    timestamptz, timestamptz, lsn,  timestamptz, duckdb::LogicalType::VARCHAR};
  return std::make_unique<duckdb::TableFunctionData>();
}

struct Statistics {
  int64_t subid = 0;
  SubscriptionStats stats;
};

void LoadStats(duckdb::ClientContext& context, duckdb::DataChunk& input,
               std::vector<std::optional<Statistics>>& rows) {
  for (const auto subid : input.data[0].Values<int64_t>()) {
    if (!subid.IsValid()) {
      rows.emplace_back();
      continue;
    }
    const auto* subscription = FindSubscription(context, subid.GetValue());
    rows.emplace_back(Statistics{
      .subid = subid.GetValue(),
      .stats = subscription ? subscription->Stats() : SubscriptionStats{},
    });
  }
}

struct Counter {
  std::string_view name;
  uint64_t SubscriptionStats::* field = nullptr;
};

constexpr Counter kCounters[] = {
  {"apply_error_count", &SubscriptionStats::apply_error_count},
  {"sync_error_count", &SubscriptionStats::sync_error_count},
  {"confl_insert_exists", &SubscriptionStats::insert_exists},
  {"confl_update_origin_differs"},
  {"confl_update_exists", &SubscriptionStats::update_exists},
  {"confl_update_missing", &SubscriptionStats::update_missing},
  {"confl_delete_origin_differs"},
  {"confl_delete_missing", &SubscriptionStats::delete_missing},
  {"confl_multiple_unique_conflicts",
   &SubscriptionStats::multiple_unique_conflicts},
};

void WriteStats(std::span<const std::optional<Statistics>> rows,
                duckdb::DataChunk& output) {
  const auto count = rows.size();
  auto subids = duckdb::FlatVector::Writer<int64_t>(output.data[0], count);
  auto resets = duckdb::FlatVector::Writer<duckdb::timestamp_tz_t>(
    output.data[1 + std::size(kCounters)], count);
  for (const auto& row : rows) {
    if (row) {
      subids.WriteValue(row->subid);
      WriteUnlessZero(resets, row->stats.stats_reset);
    } else {
      subids.WriteNull();
      resets.WriteNull();
    }
  }
  for (size_t column = 0; column < std::size(kCounters); ++column) {
    const auto field = kCounters[column].field;
    auto counters =
      duckdb::FlatVector::Writer<int64_t>(output.data[1 + column], count);
    for (const auto& row : rows) {
      if (row) {
        counters.WriteValue(
          static_cast<int64_t>(field ? row->stats.*field : uint64_t{0}));
      } else {
        counters.WriteNull();
      }
    }
  }
}

std::unique_ptr<duckdb::FunctionData> BindStats(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  names.emplace_back("subid");
  types.emplace_back(OID());
  for (const auto& counter : kCounters) {
    names.emplace_back(counter.name);
    types.emplace_back(duckdb::LogicalType::BIGINT);
  }
  names.emplace_back("stats_reset");
  types.emplace_back(duckdb::LogicalType::TIMESTAMP_TZ);
  return std::make_unique<duckdb::TableFunctionData>();
}

struct OriginsState final : duckdb::GlobalTableFunctionState {
  std::vector<ReplicationOrigin> origins;
  size_t next = 0;
};

std::unique_ptr<duckdb::FunctionData> BindOrigins(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  const auto lsn = irs::pg::PG_LSN();
  names = {"local_id", "external_id", "remote_lsn", "local_lsn"};
  types = {OID(), duckdb::LogicalType::VARCHAR, lsn, lsn};
  return std::make_unique<duckdb::TableFunctionData>();
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitOrigins(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput&) {
  auto state = std::make_unique<OriginsState>();
  state->origins = ReplicationOrigins(context);
  return state;
}

void ScanOrigins(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                 duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<OriginsState>(*input.global_state);
  const auto count =
    std::min<size_t>(state.origins.size() - state.next, STANDARD_VECTOR_SIZE);
  auto ids = duckdb::FlatVector::Writer<int64_t>(output.data[0], count);
  auto names =
    duckdb::FlatVector::Writer<duckdb::string_t>(output.data[1], count);
  auto remote = duckdb::FlatVector::Writer<uint64_t>(output.data[2], count);
  auto local = duckdb::FlatVector::Writer<uint64_t>(output.data[3], count);
  for (const auto& origin :
       std::span{state.origins}.subspan(state.next, count)) {
    ids.WriteValue(origin.id);
    names.WriteValue(duckdb::string_t{origin.name});
    remote.WriteValue(origin.remote_lsn);
    local.WriteValue(0);
  }
  state.next += count;
  output.SetCardinalityUnsafe(count);
}

}  // namespace

void RegisterSubscriptionFunctions(duckdb::BuiltinFunctions& loader) {
  duckdb::TableFunction workers{"pg_stat_get_subscription",
                                {OID()},
                                nullptr,
                                BindWorkers,
                                nullptr,
                                InitRows<Worker>};
  workers.in_out_function = RowsInOut<Worker, &LoadWorkers, &WriteWorkers>;
  loader.AddFunction(std::move(workers));
  duckdb::TableFunction stats{
    "pg_stat_get_subscription_stats",   {OID()}, nullptr, BindStats, nullptr,
    InitRows<std::optional<Statistics>>};
  stats.in_out_function =
    RowsInOut<std::optional<Statistics>, &LoadStats, &WriteStats>;
  loader.AddFunction(std::move(stats));
  duckdb::TableFunction origins{"pg_show_replication_origin_status",
                                {},
                                ScanOrigins,
                                BindOrigins,
                                InitOrigins};
  origins.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(origins));
}

}  // namespace sdb::pg
