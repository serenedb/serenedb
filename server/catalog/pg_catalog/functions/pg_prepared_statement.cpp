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

#include "server/session/client_context.hpp"
#include "server/session/client_context_state.hpp"
#include "server/session/client_data.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/catalog/types/mapping.hpp"
#include <optional>
#include <string>
#include <vector>

#include "server/catalog/system/table.hpp"
#include "server/catalog/system/array_table.hpp"

using irs::pg::Type2Oid;

namespace sdb::pg {
namespace {

struct PreparedStatement {
  std::string name;
  std::shared_ptr<duckdb::PreparedStatementEntry> entry;
  std::vector<uint32_t> parameter_types;
  std::optional<std::vector<uint32_t>> result_types;
};

std::vector<uint32_t> ParameterTypes(duckdb::PreparedStatementData& data) {
  const auto& parameters = data.unbound_statement->named_param_map;
  std::vector<uint32_t> oids(parameters.size(), irs::pg::kUnknown);
  for (const auto& [identifier, index] : parameters) {
    if (index < 1 || index > oids.size()) {
      continue;
    }
    duckdb::LogicalType type;
    if (data.TryGetType(identifier, type)) {
      oids[index - 1] = Type2Oid(type);
    } else if (const auto hint =
                 data.parameter_type_hints.find(identifier.GetIdentifierName());
               hint != data.parameter_type_hints.end()) {
      oids[index - 1] = Type2Oid(hint->second);
    }
  }
  return oids;
}

std::optional<std::vector<uint32_t>> ResultTypes(
  const duckdb::PreparedStatementData& data) {
  if (data.properties.return_type !=
      duckdb::StatementReturnType::QUERY_RESULT) {
    return std::nullopt;
  }
  std::vector<uint32_t> oids;
  oids.reserve(data.types.size());
  for (const auto& type : data.types) {
    oids.push_back(Type2Oid(type));
  }
  return oids;
}

SystemRows<PreparedStatement> LoadPreparedStatements(SystemScan& scan) {
  auto& context = scan.Context();
  std::vector<PreparedStatement> rows;
  for (const auto& [name, entry] :
       duckdb::ClientData::Get(context).prepared_statements) {
    if (duckdb::ClientContext::IsPreparedStatementHandle(name)) {
      continue;
    }
    const auto& text = name.GetIdentifierName();
    rows.push_back({.name = text,
                    .entry = entry,
                    .parameter_types = ParameterTypes(*entry->plan),
                    .result_types = ResultTypes(*entry->plan)});
  }
  return rows;
}

class PgPreparedStatement final
  : public SystemTableScan<kPgPreparedStatementSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    ArraySource<PreparedStatement>{&LoadPreparedStatements, {}, {}}};

  static constexpr auto kStatement = Shape<kSql, const PreparedStatement>(
    Col<"name">([](const auto& row) -> const auto& { return row.name; }),
    Col<"statement">([](const auto& row) -> const auto& {
      return row.entry->plan->unbound_statement->query;
    }),
    Col<"prepare_time">(
      [](const auto& row) { return row.entry->prepare_time; }),
    Col<"parameter_types">(
      [](const auto& row) -> const auto& { return row.parameter_types; }),
    Col<"result_types">(
      [](const auto& row) -> const auto& { return row.result_types; }),
    Col<"from_sql">([](const auto& row) { return row.entry->from_sql; }),
    Col<"generic_plans">([](const auto& row) {
      return static_cast<int64_t>(row.entry->generic_plans);
    }),
    Col<"custom_plans">([](const auto& row) {
      return static_cast<int64_t>(row.entry->custom_plans);
    }));

  void Row(const PreparedStatement& statement) { Emit<kStatement>(statement); }
};

}  // namespace

SystemTable gPgPreparedStatement = SystemTableOf<PgPreparedStatement>();

}  // namespace sdb::pg
