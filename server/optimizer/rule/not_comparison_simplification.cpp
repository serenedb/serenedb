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

#include "server/optimizer/rule/not_comparison_simplification.hpp"

#include "iresearch/types/expression_type.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"

namespace duckdb {

std::unique_ptr<Expression> NotComparisonSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& not_expr = downCast<BoundOperatorExpression>(bindings[0].get());
  D_ASSERT(not_expr.GetExpressionType() == ExpressionType::OPERATOR_NOT);
  D_ASSERT(not_expr.GetChildren().size() == 1);

  auto& child = not_expr.GetChildrenMutable()[0];

  const auto type = child->GetExpressionType();
  if (type == ExpressionType::OPERATOR_IS_NULL ||
      type == ExpressionType::OPERATOR_IS_NOT_NULL) {
    child->SetExpressionTypeUnsafe(type == ExpressionType::OPERATOR_IS_NULL
                                     ? ExpressionType::OPERATOR_IS_NOT_NULL
                                     : ExpressionType::OPERATOR_IS_NULL);
    changes_made = true;
    return std::move(child);
  }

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
