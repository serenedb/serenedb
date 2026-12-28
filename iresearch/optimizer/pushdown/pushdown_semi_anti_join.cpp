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
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownSemiAntiJoin(
  std::unique_ptr<LogicalOperator> op) {
  auto& join = downCast<LogicalJoin>(*op);

  // push all current filters down the left side
  RewriteChild(*op, 0);
  FilterPushdown right_pushdown(optimizer, convert_mark_joins, projection_mode);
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
  // filter pushdown happens before join order optimization, so right_anti and
  // right_semi are not possible yet here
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
  return op;
}

}  // namespace duckdb
