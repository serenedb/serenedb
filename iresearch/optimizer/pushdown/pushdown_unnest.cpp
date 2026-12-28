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

#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownExpansion(
  std::unique_ptr<LogicalOperator> op, TableIndex generated) {
  FilterPushdown child_pushdown(optimizer, options);
  std::vector<std::unique_ptr<Expression>> remaining;
  for (auto& filter : filters) {
    auto& expr = filter->filter;
    if (filter->bindings.contains(generated) || filter->has_barrier ||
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
