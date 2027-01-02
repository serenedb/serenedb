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

#include "server/parser/statement/prepare.hpp"

#include <memory>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/prepare.hpp"
#include "server/planner/planner.hpp"
#include "server/planner/routine.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/planned_ahead.hpp"
#include "server/session/prepared_statement_data.hpp"

namespace duckdb {

BoundStatement Binder::Bind(PrepareStatement& statement) {
  const bool from_sql =
    !sdb::ConnectionContext::IsPreparedStatementHandle(statement.name);
  for (auto& [name, type] : statement.parameter_type_hints) {
    BindLogicalType(type);
    if (from_sql) {
      type = WithoutModifiers(type);
    }
  }
  Planner planner{context};
  planner.binder->SetBindingMode(BindingMode::PREPARE);
  planner.parameter_type_hints = std::move(statement.parameter_type_hints);
  statement.statement->query = statement.query;
  if (const auto ahead = sdb::ConnectionContext::Get(context).TakePlannedAhead(
        statement.query)) {
    planner.binder->TakeReads(*ahead->binder, std::move(ahead->plan));
  }
  auto prepared =
    planner.PrepareSQLStatement(std::move(statement.statement), true);
  TakeOver(*planner.binder);

  auto& properties = GetStatementProperties();
  properties.result_eagerness = ResultEagerness::FORCED;
  properties.bound_all_parameters = true;
  properties.parameter_count = 0;
  properties.return_type = StatementReturnType::NOTHING;
  return {
    .plan = std::make_unique<LogicalPrepare>(
      statement.name, std::move(prepared), std::move(planner.plan)),
    .types = {LogicalType::BOOLEAN},
    .names = {"Success"},
  };
}

}  // namespace duckdb
