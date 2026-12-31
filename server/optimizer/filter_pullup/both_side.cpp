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
#include "server/optimizer/filter_pullup.hpp"
#include "server/planner/operator/set_operation.hpp"

namespace duckdb {

static bool HoldsForLeftRows(ClientContext& context, LogicalOperator& op,
                             const Expression& right_filter) {
  return op.type != LogicalOperatorType::LOGICAL_INTERSECT ||
         downCast<LogicalSetOperation>(op).AgreesOnEqualRows(context,
                                                             right_filter);
}

std::unique_ptr<LogicalOperator> FilterPullup::PullupBothSide(
  std::unique_ptr<LogicalOperator> op) {
  FilterPullup left_pullup(context, true);
  FilterPullup right_pullup(context, true);
  left_pullup.RewriteChild(*op, 0);
  right_pullup.RewriteChild(*op, 1);

  std::vector<std::unique_ptr<Expression>> stay_right;
  for (auto& filter : right_pullup.filters_expr_pullup) {
    auto& target = HoldsForLeftRows(context, *op, *filter)
                     ? left_pullup.filters_expr_pullup
                     : stay_right;
    target.push_back(std::move(filter));
  }
  if (!stay_right.empty()) {
    op->children[1] =
      GeneratePullupFilter(std::move(op->children[1]), stay_right);
  }

  if (!left_pullup.filters_expr_pullup.empty()) {
    return GeneratePullupFilter(std::move(op), left_pullup.filters_expr_pullup);
  }
  return op;
}

}  // namespace duckdb
