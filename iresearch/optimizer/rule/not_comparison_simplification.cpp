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

#include "iresearch/optimizer/rule/not_comparison_simplification.hpp"

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

NotComparisonSimplificationRule::NotComparisonSimplificationRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto op =
    std::make_unique<ExpressionMatcher>(ExpressionClass::BOUND_OPERATOR);
  op->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::OPERATOR_NOT);
  root = std::move(op);
}

std::unique_ptr<Expression> NotComparisonSimplificationRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& not_expr = downCast<BoundOperatorExpression>(bindings[0].get());
  D_ASSERT(not_expr.GetExpressionType() == ExpressionType::OPERATOR_NOT);
  D_ASSERT(not_expr.GetChildren().size() == 1);

  auto& child = not_expr.GetChildrenMutable()[0];

  if (!BoundComparisonExpression::IsComparison(*child)) {
    return nullptr;
  }

  auto& comparison = downCast<BoundFunctionExpression>(*child);
  auto negated_type =
    NegateComparisonExpression(comparison.GetExpressionType());

  BoundComparisonExpression::SetType(comparison, negated_type);
  changes_made = true;

  return std::move(child);
}

}  // namespace duckdb
