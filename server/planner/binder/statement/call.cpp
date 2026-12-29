////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/parser/statement/call.hpp"

#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/binder.hpp"

namespace duckdb {

BoundStatement Binder::Bind(CallStatement& stmt) {
  SelectStatement select_statement;
  auto select_node = std::make_unique<SelectNode>();
  auto table_function = std::make_unique<TableFunctionRef>();
  table_function->function = std::move(stmt.function);
  select_node->select_list.push_back(std::make_unique<StarExpression>());
  select_node->from_table = std::move(table_function);
  select_statement.node = std::move(select_node);

  // CALL is `SELECT * FROM func()` (which already propagates call_return_type)
  // forced to materialize.
  allow_procedure_call = true;
  auto result = Bind(select_statement);
  GetStatementProperties().result_eagerness = ResultEagerness::FORCED;
  return result;
}

}  // namespace duckdb
