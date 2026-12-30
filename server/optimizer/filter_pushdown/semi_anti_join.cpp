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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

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
      case JoinType::ANTI: {
        const auto columns = op->GetColumnBindings();
        return LogicalFilter::SelectColumns(std::move(op->children[0]),
                                            columns);
      }
      case JoinType::SEMI:
        return std::make_unique<LogicalEmptyResult>(std::move(op));
      default:
        break;
    }
  }
  if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      join.join_type == JoinType::SEMI) {
    auto& comparison_join = downCast<LogicalComparisonJoin>(*op);
    if (comparison_join.mark_index.IsValid()) {
      SimplifyNullSafeSemiJoinConditions(comparison_join);
    }
  }
  return op;
}

}  // namespace duckdb
