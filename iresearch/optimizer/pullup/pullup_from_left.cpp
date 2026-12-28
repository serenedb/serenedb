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
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_join.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPullup::PullupFromLeft(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ANY_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_EXCEPT ||
           op->type == LogicalOperatorType::LOGICAL_DELIM_JOIN);

  FilterPullup left_pullup(context, true);
  FilterPullup right_pullup(context, false);

  left_pullup.RewriteChild(*op, 0);
  right_pullup.RewriteChild(*op, 1);

  // check only for filters from the LHS
  if (!left_pullup.filters_expr_pullup.empty() &&
      right_pullup.filters_expr_pullup.empty()) {
    return GeneratePullupFilter(std::move(op), left_pullup.filters_expr_pullup);
  }
  return op;
}

}  // namespace duckdb
