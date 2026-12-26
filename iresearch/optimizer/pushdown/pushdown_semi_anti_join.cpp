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
#include "iresearch/planner/expression_nullability.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

void FilterPushdown::SimplifyNullSafeSemiJoinConditions(
  LogicalComparisonJoin& join) {
  D_ASSERT(join.join_type == JoinType::SEMI);
  NotNullExpressionAnalyzer analyzer(GetContext());
  for (auto& cond : join.conditions) {
    if (!cond.IsComparison() ||
        cond.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
      continue;
    }
    // A null-safe equality of a SEMI join is equivalent to regular equality if
    // either join key is known not to be NULL. Regular equality unlocks the
    // existing runtime-filter infrastructure.
    if (!analyzer.IsNotNull(*join.children[0], cond.GetLHS()) &&
        !analyzer.IsNotNull(*join.children[1], cond.GetRHS())) {
      continue;
    }
    cond =
      JoinCondition(cond.LeftReference()->Copy(), cond.RightReference()->Copy(),
                    ExpressionType::COMPARE_EQUAL);
  }
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownSemiAntiJoin(
  std::unique_ptr<LogicalOperator> op) {
  auto& join = downCast<LogicalJoin>(*op);

  // push all current filters down the left side
  RewriteChild(*op, 0);
  FilterPushdown right_pushdown(optimizer, options);
  right_pushdown.RewriteChild(*op, 1);

  bool left_empty =
    op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT;
  bool right_empty =
    op->children[1]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT;
  if (left_empty && right_empty) {
    // both empty: return empty result
    return std::make_unique<LogicalEmptyResult>(std::move(op));
  }
  // TODO: if semi/anti join is created from a intersect/except statement, then
  // we can
  //  push filters down into both children.
  if (left_empty) {
    // left child is empty result
    switch (join.join_type) {
      case JoinType::ANTI:
      case JoinType::SEMI:
        return std::make_unique<LogicalEmptyResult>(std::move(op));
      default:
        break;
    }
  } else if (right_empty) {
    // right child is empty result
    switch (join.join_type) {
      case JoinType::ANTI:
        // just return the left child.
        return std::move(op->children[0]);
      case JoinType::SEMI:
        return std::make_unique<LogicalEmptyResult>(std::move(op));
      default:
        break;
    }
  }
  if (join.join_type == JoinType::SEMI &&
      op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    SimplifyNullSafeSemiJoinConditions(downCast<LogicalComparisonJoin>(*op));
  }
  return op;
}

}  // namespace duckdb
