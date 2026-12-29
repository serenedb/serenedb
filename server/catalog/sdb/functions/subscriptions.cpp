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

#include "server/catalog/sdb/functions/subscriptions.hpp"

#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/system/listing.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/replication/subscription_engine.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

using duckdb::Col;

struct ErrorRow {
  std::string subscription;
  replication::SubscriptionError error;
};

const std::string* UnlessEmpty(const std::string& text) {
  return text.empty() ? nullptr : &text;
}

constexpr std::tuple kErrorColumns{
  Col{"subscription_name",
      [](const ErrorRow& row) -> const auto& { return row.subscription; }},
  Col{"schema_name",
      [](const ErrorRow& row) { return UnlessEmpty(row.error.schema); }},
  Col{"table_name",
      [](const ErrorRow& row) { return UnlessEmpty(row.error.table); }},
  Col{"sqlstate",
      [](const ErrorRow& row) {
        std::string state(5, '0');
        irs::pg::UnpackSqlState(state.data(), row.error.errcode);
        return state;
      }},
  Col{"error",
      [](const ErrorRow& row) -> const auto& { return row.error.message; }},
  Col{"error_time",
      [](const ErrorRow& row) {
        return duckdb::Value::TIMESTAMPTZ(
          duckdb::timestamp_tz_t{row.error.time});
      },
      [] { return duckdb::LogicalType::TIMESTAMP_TZ; }},
};

duckdb::ListedRows<ErrorRow> ListErrors(duckdb::ClientContext& context,
                                        duckdb::TableFunctionInitInput& input) {
  std::vector<ErrorRow> rows;
  auto& connection = ConnectionContext::Get(context);
  const auto& role = catalog::RunRole(context, input.scope);
  connection.View().Stored().ForEachIn(
    connection.Session().Place(), catalog::NameSet::Subscriptions,
    [&](std::string_view name, const catalog::ObjectPtr& subscription) {
      if (!role.MemberOf(subscription->header.owner)) {
        return;
      }
      if (auto error = subscription->RunningAs<replication::SubscriptionState>()
                         .LastError()) {
        rows.push_back({std::string{name}, *std::move(error)});
      }
    });
  return rows;
}

}  // namespace

void RegisterSubscriptionErrorFunctions(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(duckdb::ListingFunction<kErrorColumns, ListErrors>(
    "sdb_subscription_errors"));
}

}  // namespace sdb::connector
