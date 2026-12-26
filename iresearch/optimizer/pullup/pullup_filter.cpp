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

#include "iresearch/optimizer/filter_pullup.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPullup::PullupFilter(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_FILTER);

  auto& filter = downCast<LogicalFilter>(*op);
  if (filter.HasOwnVolatileExpressions()) {
    return FinishPullup(std::move(op));
  }
  if (can_pullup && !filter.HasProjectionMap()) {
    std::unique_ptr<LogicalOperator> child = std::move(op->children[0]);
    child = Rewrite(std::move(child));
    // moving filter's expressions
    for (idx_t i = 0; i < op->expressions.size(); ++i) {
      filters_expr_pullup.push_back(std::move(op->expressions[i]));
    }
    return child;
  }
  RewriteChild(*op, 0);
  return op;
}

}  // namespace duckdb
