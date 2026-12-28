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

#include "iresearch/planner/expression_iterator.hpp"

#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static void ReplaceExpressionInPlace(std::unique_ptr<Expression>& expr,
                                     const Expression& target,
                                     const Expression& replacement) {
  if (expr->Equals(target)) {
    expr = replacement.Copy();
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ReplaceExpressionInPlace(child, target, replacement);
    });
}

std::unique_ptr<Expression> ExpressionIterator::ReplaceExpression(
  const Expression& expr, const Expression& target,
  const Expression& replacement) {
  auto result = expr.Copy();
  ReplaceExpressionInPlace(result, target, replacement);
  return result;
}

bool ExpressionIterator::CapturesErrors(const Expression& expr,
                                        bool lazy_arguments) {
  if (expr.GetExpressionType() == ExpressionType::OPERATOR_TRY) {
    return true;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
    auto lambda_expr = downCast<BoundLambdaExpression>(expr).LambdaExpr();
    return lazy_arguments && lambda_expr &&
           CapturesErrors(*lambda_expr, lazy_arguments);
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    lazy_arguments =
      lazy_arguments ||
      downCast<BoundFunctionExpression>(expr).Function().GetLazyArguments();
  }
  return AnyChild(expr, [&](const Expression& child) {
    return CapturesErrors(child, lazy_arguments);
  });
}

bool ExpressionIterator::IsGuarded(const Expression& expr,
                                   const Expression& child, idx_t child_no) {
  switch (expr.GetExpressionType()) {
    case ExpressionType::CONJUNCTION_AND:
    case ExpressionType::CONJUNCTION_OR:
    case ExpressionType::CASE_EXPR:
    case ExpressionType::OPERATOR_COALESCE:
      return child_no >= 1;
    case ExpressionType::COMPARE_IN:
    case ExpressionType::COMPARE_NOT_IN:
    case ExpressionType::COMPARE_BETWEEN:
      return child_no >= 2 && child.IsObservable();
    case ExpressionType::OPERATOR_TRY:
      return true;
    default:
      return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
             downCast<BoundFunctionExpression>(expr)
               .Function()
               .GetLazyArguments();
  }
}

}  // namespace duckdb
