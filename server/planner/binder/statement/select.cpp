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

#include "server/parser/statement/select.hpp"

#include "server/planner/binder.hpp"
#include "server/planner/bound_query_node.hpp"
#include "server/planner/operator/get.hpp"

namespace duckdb {

BoundStatement Binder::Bind(SelectStatement& stmt) {
  auto& properties = GetStatementProperties();
  properties.result_eagerness = ResultEagerness::AUTO;
  properties.return_type = StatementReturnType::QUERY_RESULT;
  auto result = Bind(*stmt.node);
  // A bare table-function passthrough honors the function's call_return_type
  // (e.g. a CONNECT-routed DDL/SET reports as NOTHING), but only when the
  // function opts in via a non-default modifier.
  if (result.plan) {
    auto get = GetPassthroughTableFunctionGet(*result.plan);
    if (get &&
        get->function.call_return_type != StatementReturnType::QUERY_RESULT) {
      properties.return_type = get->function.call_return_type;
    }
  }
  return result;
}

}  // namespace duckdb
