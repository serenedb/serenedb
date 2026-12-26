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

#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//! Casting a variable-size value to VARIANT throws if the encoded row exceeds
//! the maximum size, even for TRY_CAST
static bool ContainsThrowingVariantCast(const Expression& expr) {
  if (BoundCastExpression::IsCast(expr)) {
    auto& cast = downCast<BoundFunctionExpression>(expr);
    auto source_type = BoundCastExpression::SourceType(cast);
    if (BoundCastExpression::TargetType(cast).id() == LogicalTypeId::VARIANT &&
        source_type.id() != LogicalTypeId::VARIANT &&
        !TypeIsConstantSize(source_type.InternalType())) {
      return true;
    }
  }
  return ExpressionIterator::AnyChild(expr, ContainsThrowingVariantCast);
}

//! Folding a NULL check removes its child from the plan
static bool CanDropNullCheckChild(const Expression& child, bool inside_try) {
  return !ContainsThrowingVariantCast(child) &&
         !(inside_try && child.CanThrow());
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(
  BoundOperatorExpression& expr, std::unique_ptr<Expression>& expr_ptr) {
  bool all_have_stats = true;
  std::vector<std::unique_ptr<BaseStatistics>> child_stats;
  child_stats.reserve(expr.GetChildrenMutable().size());
  const auto outer_inside_try = inside_try;
  inside_try =
    inside_try || expr.GetExpressionType() == ExpressionType::OPERATOR_TRY;
  for (auto& child : expr.GetChildrenMutable()) {
    auto stats = PropagateExpression(child);
    if (!stats) {
      all_have_stats = false;
    }
    child_stats.push_back(std::move(stats));
  }
  inside_try = outer_inside_try;
  if (!all_have_stats) {
    return nullptr;
  }
  switch (expr.GetExpressionType()) {
    case ExpressionType::OPERATOR_COALESCE:
      // COALESCE, merge stats of all children
      for (idx_t i = 0; i < expr.GetChildrenMutable().size(); i++) {
        D_ASSERT(child_stats[i]);
        if (!child_stats[i]->CanHaveNoNull()) {
          // this child is always NULL, we can remove it from the coalesce
          // UNLESS there is only one node remaining
          if (expr.GetChildrenMutable().size() > 1) {
            expr.GetChildrenMutable().erase(expr.GetChildrenMutable().begin() +
                                            i);
            child_stats.erase(child_stats.begin() + i);
            i--;
            removed_expressions = true;
          }
        } else if (!child_stats[i]->CanHaveNull()) {
          // coalesce child cannot have NULL entries
          // this is the last coalesce node that influences the result
          // we can erase any children after this node
          if (i + 1 < expr.GetChildrenMutable().size()) {
            expr.GetChildrenMutable().erase(
              expr.GetChildrenMutable().begin() + NumericCast<int64_t>(i + 1),
              expr.GetChildrenMutable().end());
            child_stats.erase(child_stats.begin() + NumericCast<int64_t>(i + 1),
                              child_stats.end());
            removed_expressions = true;
          }
          break;
        }
      }
      D_ASSERT(!expr.GetChildrenMutable().empty());
      D_ASSERT(expr.GetChildrenMutable().size() == child_stats.size());
      if (expr.GetChildrenMutable().size() == 1) {
        // coalesce of one entry: simply return that entry
        expr_ptr = Expression::PreserveReturnType(
          expr.GetReturnType(), std::move(expr.GetChildrenMutable()[0]));
      } else {
        // coalesce of multiple entries
        // merge the stats
        for (idx_t i = 1; i < expr.GetChildrenMutable().size(); i++) {
          child_stats[0]->Merge(*child_stats[i], StatsMergeType::EXPAND_BOUNDS);
        }
      }
      return std::move(child_stats[0]);
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL: {
      const bool never_null = !child_stats[0]->CanHaveNull();
      if ((!never_null && child_stats[0]->CanHaveNoNull()) ||
          !CanDropNullCheckChild(*expr.GetChildren()[0], inside_try)) {
        return nullptr;
      }
      const bool is_null_check =
        expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL;
      expr_ptr = std::make_unique<BoundConstantExpression>(
        Value::BOOLEAN(never_null != is_null_check));
      return PropagateExpression(expr_ptr);
    }
    default:
      return nullptr;
  }
}

}  // namespace duckdb
