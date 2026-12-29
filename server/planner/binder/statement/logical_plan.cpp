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

#include "server/parser/statement/logical_plan.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/planner/binder.hpp"

namespace duckdb {

TableIndex GetMaxTableIndex(LogicalOperator& op) {
  StackDepth::Check();
  TableIndex result(0);
  for (auto& child : op.children) {
    auto max_child_index = GetMaxTableIndex(*child);
    result = std::max<TableIndex>(result, max_child_index);
  }
  auto indexes = op.GetTableIndex();
  for (auto& index : indexes) {
    result = std::max<TableIndex>(result, index);
  }
  return result;
}

BoundStatement Binder::Bind(LogicalPlanStatement& stmt) {
  BoundStatement result;
  result.types = stmt.plan->types;
  result.names.reserve(result.types.size());
  for (idx_t i = 0; i < result.types.size(); i++) {
    result.names.emplace_back(absl::StrCat("col", i));
  }
  result.plan = std::move(stmt.plan);

  auto& properties = GetStatementProperties();
  properties.result_eagerness = ResultEagerness::AUTO;
  properties.return_type =
    StatementReturnType::QUERY_RESULT;  // TODO could also be something else

  if (parent) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("LogicalPlanStatement should be bound in root binder"));
  }
  global_binder_state->bound_tables = GetMaxTableIndex(*result.plan).index + 1;
  return result;
}

}  // namespace duckdb
