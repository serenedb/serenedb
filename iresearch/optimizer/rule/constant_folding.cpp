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

#include "iresearch/optimizer/rule/constant_folding.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//! The ConstantFoldingExpressionMatcher matches on any expression that may be
//! foldable
class ConstantFoldingExpressionMatcher : public FoldableConstantMatcher {
 public:
  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override {
    if (!CanMatch(expr.GetExpressionClass(), expr.GetExpressionType())) {
      return false;
    }
    bindings.push_back(expr);
    return true;
  }
  // we also do not match on ConstantExpressions, because we cannot fold those
  // any further
  bool CanMatch(ExpressionClass expression_class,
                ExpressionType expression_type) const override {
    return expression_type != ExpressionType::VALUE_CONSTANT &&
           FoldableConstantMatcher::CanMatch(expression_class, expression_type);
  }
};

ConstantFoldingRule::ConstantFoldingRule() {
  root = std::make_unique<ConstantFoldingExpressionMatcher>();
}

static bool EvaluatesEveryChild(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION:
      return !ExpressionIterator::AnyChild(expr, [](const Expression& child) {
        return child.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA ||
               (child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
                downCast<BoundConstantExpression>(child).GetValue().IsNull());
      });
    case ExpressionClass::BOUND_OPERATOR:
      return expr.GetExpressionType() != ExpressionType::OPERATOR_COALESCE &&
             expr.GetExpressionType() != ExpressionType::OPERATOR_TRY;
    default:
      return false;
  }
}

std::unique_ptr<Expression> ConstantFoldingRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) const {
  auto& root = bindings[0].get();
  if (rewriter.ChildNotFoldable() || !root.IsFoldable()) {
    rewriter.MarkNotFoldable();
    return nullptr;
  }
  if (rewriter.ChildThrows() && EvaluatesEveryChild(root)) {
    rewriter.MarkThrows();
    return nullptr;
  }
  // use an ExpressionExecutor to execute the expression
  Value result_value;
  auto fold_result =
    ExpressionExecutor::EvaluateFoldable(rewriter.context, root, result_value);
  if (fold_result == ExpressionExecutor::FoldResult::THROWS) {
    rewriter.MarkThrows();
  }
  if (fold_result != ExpressionExecutor::FoldResult::FOLDED) {
    return nullptr;
  }
  D_ASSERT(result_value.type().InternalType() ==
           root.GetReturnType().InternalType());
  // now get the value from the result vector and insert it back into the plan
  // as a constant expression
  return std::make_unique<BoundConstantExpression>(result_value);
}

}  // namespace duckdb
