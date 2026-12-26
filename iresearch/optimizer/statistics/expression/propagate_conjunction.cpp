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

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(
  BoundConjunctionExpression& expr, std::unique_ptr<Expression>& expr_ptr) {
  auto is_and = expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
  for (idx_t expr_idx = 0; expr_idx < expr.GetChildrenMutable().size();
       expr_idx++) {
    auto& child = expr.GetChildrenMutable()[expr_idx];
    auto stats = PropagateExpression(child);
    if (child->IsVolatile()) {
      break;
    }
    if (!child->IsFoldable()) {
      continue;
    }
    // we have a constant in a conjunction
    // we (1) either prune the child
    // or (2) replace the entire conjunction with a constant
    Value constant;
    if (!ExpressionExecutor::TryEvaluateFoldable(context, *child, constant) ||
        constant.IsNull()) {
      continue;
    }
    auto b = BooleanValue::Get(constant);
    bool prune_child = false;
    bool constant_value = true;
    if (b) {
      // true
      if (is_and) {
        // true in and: prune child
        prune_child = true;
      } else {
        // true in OR: replace with TRUE
        constant_value = true;
      }
    } else {
      // false
      if (is_and) {
        // false in AND: replace with FALSE
        constant_value = false;
      } else {
        // false in OR: prune child
        prune_child = true;
      }
    }
    if (prune_child) {
      expr.GetChildrenMutable().erase(expr.GetChildrenMutable().begin() +
                                      expr_idx);
      expr_idx--;
      removed_expressions = true;
      continue;
    }
    expr_ptr =
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(constant_value));
    return PropagateExpression(expr_ptr);
  }
  if (expr.GetChildrenMutable().empty()) {
    // if there are no children left, replace the conjunction with TRUE (for
    // AND) or FALSE (for OR)
    expr_ptr =
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(is_and));
    return PropagateExpression(expr_ptr);
  } else if (expr.GetChildrenMutable().size() == 1) {
    // if there is one child left, replace the conjunction with that one child
    expr_ptr = std::move(expr.GetChildrenMutable()[0]);
  }
  return nullptr;
}

}  // namespace duckdb
