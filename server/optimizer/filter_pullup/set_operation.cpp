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

#include "server/planner/operator/set_operation.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pullup.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

static void ReplaceFilterTableIndex(Expression& expr,
                                    LogicalSetOperation& setop) {
  if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    auto& colref = downCast<BoundColumnRefExpression>(expr);
    D_ASSERT(colref.Depth() == 0);

    colref.BindingMutable().table_index = setop.table_index;
    return;
  }
  ExpressionIterator::EnumerateChildren(
    expr, [&](Expression& child) { ReplaceFilterTableIndex(child, setop); });
}

std::unique_ptr<LogicalOperator> FilterPullup::PullupSetOperation(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_INTERSECT ||
           op->type == LogicalOperatorType::LOGICAL_EXCEPT);
  can_pullup = true;
  if (op->type == LogicalOperatorType::LOGICAL_INTERSECT) {
    op = PullupBothSide(std::move(op));
  } else {
    // EXCEPT only pull ups from LHS
    op = PullupFromLeft(std::move(op));
  }
  if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
    auto& filter = downCast<LogicalFilter>(*op);
    auto& setop = downCast<LogicalSetOperation>(*filter.children[0]);
    for (idx_t i = 0; i < filter.expressions.size(); ++i) {
      ReplaceFilterTableIndex(*filter.expressions[i], setop);
    }
  }
  return op;
}

}  // namespace duckdb
