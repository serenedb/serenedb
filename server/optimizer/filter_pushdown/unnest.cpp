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

#include "server/optimizer/filter_pushdown.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/operator/empty_result.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownExpansion(
  std::unique_ptr<LogicalOperator> op, TableIndex generated) {
  FilterPushdown child_pushdown(optimizer, options);
  std::vector<std::unique_ptr<Expression>> remaining;
  for (auto& filter : filters) {
    auto& expr = filter->filter;
    if (filter->bindings.contains(generated) || filter->HasBarrier() ||
        expr->IsVolatile() ||
        BoundCastExpression::CanThrowBesidesAnnotations(*expr)) {
      remaining.push_back(std::move(expr));
    } else if (child_pushdown.AddFilter(std::move(expr)) ==
               FilterResult::UNSATISFIABLE) {
      return std::make_unique<LogicalEmptyResult>(std::move(op));
    }
  }
  child_pushdown.GenerateFilters();
  child_pushdown.RewriteChild(*op, 0);
  if (op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
    return std::make_unique<LogicalEmptyResult>(std::move(op));
  }
  return AddLogicalFilter(std::move(op), std::move(remaining));
}

}  // namespace duckdb
