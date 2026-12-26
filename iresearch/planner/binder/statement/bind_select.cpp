////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_query_node.hpp"
#include "iresearch/planner/operator/logical_get.hpp"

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
