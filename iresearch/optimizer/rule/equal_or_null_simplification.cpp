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

#include "iresearch/optimizer/rule/equal_or_null_simplification.hpp"

#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool IsPredicateRoot(LogicalOperator& op, bool is_root) {
  if (!is_root) {
    return false;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      return true;
    default:
      return false;
  }
}

EqualOrNullSimplification::EqualOrNullSimplification(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // match on OR conjunction
  auto op = std::make_unique<ConjunctionExpressionMatcher>();
  op->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::CONJUNCTION_OR);
  op->policy = SetMatcher::Policy::SOME;

  // equi comparison on one side
  auto equal_child = std::make_unique<ComparisonExpressionMatcher>();
  equal_child->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::COMPARE_EQUAL);
  equal_child->policy = SetMatcher::Policy::SOME;
  op->matchers.push_back(std::move(equal_child));

  // AND conjunction on the other
  auto and_child = std::make_unique<ConjunctionExpressionMatcher>();
  and_child->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::CONJUNCTION_AND);
  and_child->policy = SetMatcher::Policy::SOME;

  // IS NULL tests inside AND
  auto isnull_child = std::make_unique<ExpressionMatcher>();
  isnull_child->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::OPERATOR_IS_NULL);
  // I could try to use std::make_uniq for a copy, but it's available from C++14
  // only
  auto isnull_child2 = std::make_unique<ExpressionMatcher>();
  isnull_child2->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::OPERATOR_IS_NULL);
  and_child->matchers.push_back(std::move(isnull_child));
  and_child->matchers.push_back(std::move(isnull_child2));

  op->matchers.push_back(std::move(and_child));
  root = std::move(op);
}

// a=b OR (a IS NULL AND b IS NULL) to a IS NOT DISTINCT FROM b
static std::unique_ptr<Expression> TryRewriteEqualOrIsNull(
  Expression& equal_expr, Expression& and_expr) {
  if (equal_expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL ||
      and_expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
    return nullptr;
  }

  auto& equal_cast = downCast<BoundFunctionExpression>(equal_expr);
  auto& and_cast = downCast<BoundConjunctionExpression>(and_expr);
  if (equal_cast.IsVolatile()) {
    return nullptr;
  }

  if (and_cast.GetChildren().size() != 2) {
    return nullptr;
  }

  // Make sure on the AND conjunction the relevant conditions appear
  auto& a_exp = BoundComparisonExpression::Left(equal_cast);
  auto& b_exp = BoundComparisonExpression::Right(equal_cast);
  bool a_is_null_found = false;
  bool b_is_null_found = false;

  for (const auto& item : and_cast.GetChildren()) {
    auto& next_exp = *item;

    if (next_exp.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) {
      auto& next_exp_cast = downCast<BoundOperatorExpression>(next_exp);
      auto& child = *next_exp_cast.GetChildren()[0];

      // Test for equality on both 'a' and 'b' expressions
      if (Expression::Equals(child, a_exp)) {
        a_is_null_found = true;
      } else if (Expression::Equals(child, b_exp)) {
        b_is_null_found = true;
      } else {
        return nullptr;
      }
    } else {
      return nullptr;
    }
  }
  if (a_is_null_found && b_is_null_found) {
    return BoundComparisonExpression::Create(
      ExpressionType::COMPARE_NOT_DISTINCT_FROM,
      std::move(BoundComparisonExpression::LeftMutable(equal_cast)),
      std::move(BoundComparisonExpression::RightMutable(equal_cast)));
  }
  return nullptr;
}

std::unique_ptr<Expression> EqualOrNullSimplification::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  if (!IsPredicateRoot(op, is_root)) {
    return nullptr;
  }

  const Expression& or_exp = bindings[0].get();

  if (or_exp.GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
    return nullptr;
  }

  const auto& or_exp_cast = downCast<BoundConjunctionExpression>(or_exp);

  if (or_exp_cast.GetChildren().size() != 2) {
    return nullptr;
  }

  auto& left_exp = *or_exp_cast.GetChildren()[0];
  auto& right_exp = *or_exp_cast.GetChildren()[1];
  // Test for: a=b OR (a IS NULL AND b IS NULL)
  auto first_try = TryRewriteEqualOrIsNull(left_exp, right_exp);
  if (first_try) {
    return first_try;
  }
  // Test for: (a IS NULL AND b IS NULL) OR a=b
  return TryRewriteEqualOrIsNull(right_exp, left_exp);
}

}  // namespace duckdb
