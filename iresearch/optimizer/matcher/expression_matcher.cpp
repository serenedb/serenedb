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

#include "iresearch/optimizer/matcher/expression_matcher.hpp"

#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

bool ExpressionMatcher::Match(
  Expression& expr, std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (type && !type->Match(expr.GetReturnType())) {
    return false;
  }
  if (expr_type && !expr_type->Match(expr.GetExpressionType())) {
    return false;
  }
  if (expr_class != ExpressionClass::INVALID &&
      expr_class != expr.GetExpressionClass()) {
    return false;
  }
  bindings.push_back(expr);
  return true;
}

bool ExpressionMatcher::CanMatch(
  ExpressionClass expression_class, ExpressionType expression_type,
  optional_ptr<const Identifier> function_name) const {
  if (expr_type && !expr_type->Match(expression_type)) {
    return false;
  }
  return expr_class == ExpressionClass::INVALID ||
         expr_class == expression_class;
}

bool ComparisonExpressionMatcher::CanMatch(
  ExpressionClass expression_class, ExpressionType expression_type,
  optional_ptr<const Identifier> function_name) const {
  return ExpressionMatcher::CanMatch(expression_class, expression_type,
                                     function_name) &&
         BoundComparisonExpression::IsComparison(expression_type);
}

bool InClauseExpressionMatcher::CanMatch(
  ExpressionClass expression_class, ExpressionType expression_type,
  optional_ptr<const Identifier> function_name) const {
  return ExpressionMatcher::CanMatch(expression_class, expression_type,
                                     function_name) &&
         expression_type == ExpressionType::COMPARE_IN;
}

bool FunctionExpressionMatcher::CanMatch(
  ExpressionClass expression_class, ExpressionType expression_type,
  optional_ptr<const Identifier> function_name) const {
  if (!ExpressionMatcher::CanMatch(expression_class, expression_type,
                                   function_name)) {
    return false;
  }
  return !function || !function_name || function->Match(*function_name);
}

bool FoldableConstantMatcher::CanMatch(
  ExpressionClass expression_class, ExpressionType expression_type,
  optional_ptr<const Identifier> function_name) const {
  return expression_class != ExpressionClass::BOUND_LAMBDA &&
         !Expression::IsNeverFoldable(expression_class);
}

bool CaseExpressionMatcher::Match(
  Expression& expr_p,
  std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (!ExpressionMatcher::Match(expr_p, bindings)) {
    return false;
  }
  return true;
}

bool ComparisonExpressionMatcher::Match(
  Expression& expr_p,
  std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (!ExpressionMatcher::Match(expr_p, bindings)) {
    return false;
  }
  auto& expr = downCast<BoundFunctionExpression>(expr_p);
  if (!BoundComparisonExpression::IsComparison(expr.GetExpressionType())) {
    return false;
  }
  return SetMatcher::Match(matchers, expr.GetChildrenMutable(), bindings,
                           policy);
}

bool CastExpressionMatcher::Match(
  Expression& expr_p,
  std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (!ExpressionMatcher::Match(expr_p, bindings)) {
    return false;
  }
  if (!BoundCastExpression::IsCast(expr_p)) {
    return false;
  }
  if (!matcher) {
    return true;
  }
  auto& expr = downCast<BoundFunctionExpression>(expr_p);
  return matcher->Match(*BoundCastExpression::ChildMutable(expr), bindings);
}

bool InClauseExpressionMatcher::Match(
  Expression& expr_p,
  std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (!ExpressionMatcher::Match(expr_p, bindings)) {
    return false;
  }
  auto& expr = downCast<BoundOperatorExpression>(expr_p);
  if (expr.GetExpressionType() != ExpressionType::COMPARE_IN ||
      expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN) {
    return false;
  }
  return SetMatcher::Match(matchers, expr.GetChildrenMutable(), bindings,
                           policy);
}

InUniformExpressionMatcher::InUniformExpressionMatcher()
  : ExpressionMatcher(ExpressionClass::BOUND_OPERATOR) {
  std::vector<ExpressionType> types;
  types.emplace_back(ExpressionType::COMPARE_IN);
  types.emplace_back(ExpressionType::COMPARE_NOT_IN);
  expr_type = std::make_unique<ManyExpressionTypeMatcher>(types);
}

bool InUniformExpressionMatcher::Match(
  Expression& expr_p,
  std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (!ExpressionMatcher::Match(expr_p, bindings)) {
    return false;
  }
  auto& expr = downCast<BoundOperatorExpression>(expr_p);

  auto& entries = expr.GetChildrenMutable();
  if (entries.size() < 2) {
    return false;
  }

  if (!probe_matcher->Match(*entries[0], bindings)) {
    return false;
  }

  for (idx_t i = 1; i < entries.size(); ++i) {
    if (!child_matcher->Match(*entries[i], bindings)) {
      return false;
    }
  }

  return true;
}

bool ConjunctionExpressionMatcher::Match(
  Expression& expr_p,
  std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (!ExpressionMatcher::Match(expr_p, bindings)) {
    return false;
  }
  auto& expr = downCast<BoundConjunctionExpression>(expr_p);
  if (!SetMatcher::Match(matchers, expr.GetChildrenMutable(), bindings,
                         policy)) {
    return false;
  }
  return true;
}

bool FunctionExpressionMatcher::Match(
  Expression& expr_p,
  std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (!ExpressionMatcher::Match(expr_p, bindings)) {
    return false;
  }
  auto& expr = downCast<BoundFunctionExpression>(expr_p);
  if (!FunctionMatcher::Match(function, expr.Function().GetName())) {
    return false;
  }
  if (!SetMatcher::Match(matchers, expr.GetChildrenMutable(), bindings,
                         policy)) {
    return false;
  }
  return true;
}

bool AggregateExpressionMatcher::Match(
  Expression& expr_p,
  std::vector<std::reference_wrapper<Expression>>& bindings) {
  if (!ExpressionMatcher::Match(expr_p, bindings)) {
    return false;
  }
  auto& expr = downCast<BoundAggregateExpression>(expr_p);
  if (expr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT) {
    return false;
  }
  if (!FunctionMatcher::Match(function, expr.Function().GetName())) {
    return false;
  }
  // we should create matchers for these in the future
  if (expr.GetFilter() || expr.GetOrderBys() ||
      expr.GetAggregateType() != AggregateType::NON_DISTINCT) {
    return false;
  }
  if (!SetMatcher::Match(matchers, expr.GetChildrenMutable(), bindings,
                         policy)) {
    return false;
  }
  return true;
}

bool FoldableConstantMatcher::Match(
  Expression& expr, std::vector<std::reference_wrapper<Expression>>& bindings) {
  // we match on ANY expression that is a scalar expression
  if (!expr.IsFoldable()) {
    return false;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
    // a lambda has no value of its own, so it cannot be replaced by a constant
    // - it does not stop the function it belongs to from being folded though
    return false;
  }
  bindings.push_back(expr);
  return true;
}

bool StableExpressionMatcher::Match(
  Expression& expr, std::vector<std::reference_wrapper<Expression>>& bindings) {
  // we match on ANY expression that is a stable expression
  if (expr.IsVolatile()) {
    return false;
  }
  bindings.push_back(expr);
  return true;
}

}  // namespace duckdb
