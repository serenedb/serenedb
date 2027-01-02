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

#include "server/optimizer/rule/comparison_simplification.hpp"

#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"

namespace duckdb {
namespace {

bool CompareDateWithTimestamp(ClientContext& context,
                              BoundFunctionExpression& expr,
                              BoundFunctionExpression& cast_expression,
                              const Value& constant_value, Value& cast_constant,
                              bool column_ref_left,
                              std::unique_ptr<Expression>& replacement) {
  auto timestamp = constant_value.GetValue<timestamp_t>();
  if (!timestamp.IsFinite()) {
    return false;
  }
  auto op = expr.GetExpressionType();

  // Non-midnight TIMESTAMPs cannot equal DATE values.
  switch (op) {
    case ExpressionType::COMPARE_EQUAL:
      // d =  T   -> false, preserving NULL
      replacement = ExpressionRewriter::ConstantOrNull(
        context, std::move(BoundCastExpression::ChildMutable(cast_expression)),
        Value::BOOLEAN(false));
      return true;
    case ExpressionType::COMPARE_NOTEQUAL:
      // d != T   -> true, preserving NULL
      replacement = ExpressionRewriter::ConstantOrNull(
        context, std::move(BoundCastExpression::ChildMutable(cast_expression)),
        Value::BOOLEAN(true));
      return true;
    case ExpressionType::COMPARE_DISTINCT_FROM:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      if (BoundCastExpression::Child(cast_expression).IsVolatile()) {
        return false;
      }
      // d IS DISTINCT FROM T     -> true
      // d IS NOT DISTINCT FROM T -> false
      replacement = std::make_unique<BoundConstantExpression>(
        Value::BOOLEAN(op == ExpressionType::COMPARE_DISTINCT_FROM));
      return true;
    default:
      break;
  }

  // The examples describe the column-left form; column-right comparisons invert
  // the day bump.
  bool add_one_day;
  switch (op) {
    case ExpressionType::COMPARE_LESSTHAN:
      // d <  T   -> d <  DATE '2024-06-16'  -- needs +1
      add_one_day = column_ref_left;
      break;
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      // d >= T   -> d >= DATE '2024-06-16'  -- needs +1
      add_one_day = column_ref_left;
      break;
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      // d <= T   -> d <= DATE '2024-06-15'  -- no +1
      add_one_day = !column_ref_left;
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
      // d >  T   -> d >  DATE '2024-06-15'  -- no +1
      add_one_day = !column_ref_left;
      break;
    default:
      return false;
  }
  if (add_one_day) {
    cast_constant =
      Value::DATE(date_t(cast_constant.GetValue<date_t>().days + 1));
  }
  return true;
}

bool IsCondition(const Expression& expr) {
  if (expr.GetReturnType().id() != LogicalTypeId::BOOLEAN) {
    return false;
  }
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION: {
      idx_t field;
      return !BoundCastExpression::IsCast(expr) &&
             !TryGetStructExtractChildIndex(
               downCast<BoundFunctionExpression>(expr), field);
    }
    case ExpressionClass::BOUND_CONJUNCTION:
    case ExpressionClass::BOUND_OPERATOR:
      return true;
    default:
      return false;
  }
}

std::unique_ptr<Expression> Negated(std::unique_ptr<Expression> condition) {
  if (BoundComparisonExpression::IsComparison(*condition)) {
    auto& comparison = downCast<BoundFunctionExpression>(*condition);
    BoundComparisonExpression::SetType(
      comparison, NegateComparisonExpression(comparison.GetExpressionType()));
    return condition;
  }
  return std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT,
                                                   std::move(condition));
}

}  // namespace

std::unique_ptr<Expression> RowComparisonSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  if (!is_root || op.type != LogicalOperatorType::LOGICAL_FILTER) {
    return nullptr;
  }
  auto& left = downCast<BoundFunctionExpression>(bindings[1].get());
  auto& right = downCast<BoundFunctionExpression>(bindings[2].get());
  if (left.Function().GetName() != "row" ||
      right.Function().GetName() != "row") {
    return nullptr;
  }
  auto& left_children = left.GetChildrenMutable();
  auto& right_children = right.GetChildrenMutable();
  if (left_children.empty() || left_children.size() != right_children.size()) {
    return nullptr;
  }
  for (idx_t child_idx = 0; child_idx < left_children.size(); child_idx++) {
    auto& left_child = *left_children[child_idx];
    auto& right_child = *right_children[child_idx];
    if (left_child.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
        right_child.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
        left_child.GetReturnType().IsNested() ||
        left_child.GetReturnType() != right_child.GetReturnType()) {
      return nullptr;
    }
  }

  auto result = std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND);
  for (idx_t child_idx = 0; child_idx < left_children.size(); child_idx++) {
    result->GetChildrenMutable().push_back(BoundComparisonExpression::Create(
      ExpressionType::COMPARE_NOT_DISTINCT_FROM,
      std::move(left_children[child_idx]),
      std::move(right_children[child_idx])));
  }
  return std::move(result);
}

std::unique_ptr<Expression> ComparisonSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& expr = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& constant_expr = bindings[1].get();
  auto& left = BoundComparisonExpression::LeftMutable(expr);
  auto& right = BoundComparisonExpression::RightMutable(expr);
  bool column_ref_left = !RefersToSameObject(*left, constant_expr);
  auto& column_ref_expr = column_ref_left ? *left : *right;
  // the constant_expr is a scalar expression that we have to fold
  // use an ExpressionExecutor to execute the expression
  D_ASSERT(constant_expr.IsFoldable());
  Value constant_value;
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, constant_expr,
                                               constant_value)) {
    return nullptr;
  }
  if (constant_value.IsNull() && column_ref_expr.GetExpressionClass() ==
                                   ExpressionClass::BOUND_COLUMN_REF) {
    if (expr.GetExpressionType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
      return std::make_unique<BoundOperatorExpression>(
        ExpressionType::OPERATOR_IS_NULL,
        column_ref_left ? std::move(left) : std::move(right));
    }
    if (expr.GetExpressionType() == ExpressionType::COMPARE_DISTINCT_FROM) {
      return std::make_unique<BoundOperatorExpression>(
        ExpressionType::OPERATOR_IS_NOT_NULL,
        column_ref_left ? std::move(left) : std::move(right));
    }
  }
  if (constant_value.IsNull() &&
      !ComparisonAcceptsNulls(expr.GetExpressionType())) {
    // comparison with constant NULL, return NULL
    return std::make_unique<BoundConstantExpression>(
      Value(LogicalType::BOOLEAN));
  }
  if (IsCondition(column_ref_expr) && !constant_value.IsNull()) {
    const auto type = expr.GetExpressionType();
    const bool is_different = type == ExpressionType::COMPARE_NOTEQUAL;
    if (is_different || type == ExpressionType::COMPARE_EQUAL ||
        (type == ExpressionType::COMPARE_NOT_DISTINCT_FROM && is_root &&
         op.type == LogicalOperatorType::LOGICAL_FILTER)) {
      auto condition = column_ref_left ? std::move(left) : std::move(right);
      return BooleanValue::Get(constant_value) == is_different
               ? Negated(std::move(condition))
               : std::move(condition);
    }
  }
  if (BoundCastExpression::IsCast(column_ref_expr)) {
    //! Here we check if we can apply the expression on the constant side
    //! We can do this if the cast itself is invertible and casting the constant
    //! is invertible in practice.
    auto& cast_expression = downCast<BoundFunctionExpression>(column_ref_expr);
    if (!BoundCastExpression::CanCompareSource(cast_expression,
                                               expr.GetExpressionType())) {
      return nullptr;
    }
    const auto source_type = BoundCastExpression::SourceType(cast_expression);
    auto source_constant =
      BoundCastExpression::TryInvertConstant(source_type, constant_value);
    if (!source_constant) {
      if (source_type.id() != LogicalTypeId::DATE ||
          constant_value.type().id() != LogicalTypeId::TIMESTAMP) {
        return nullptr;
      }
      source_constant = constant_value.DefaultTryCastAs(source_type);
      std::unique_ptr<Expression> replacement;
      if (!source_constant ||
          !CompareDateWithTimestamp(rewriter.context, expr, cast_expression,
                                    constant_value, *source_constant,
                                    column_ref_left, replacement)) {
        return nullptr;
      }
      if (replacement) {
        return replacement;
      }
    }

    //! We can cast, now we change our column_ref_expression from an operator
    //! cast to a column reference
    auto child_expression =
      std::move(BoundCastExpression::ChildMutable(cast_expression));
    auto new_constant_expr =
      std::make_unique<BoundConstantExpression>(std::move(*source_constant));
    if (column_ref_left) {
      left = std::move(child_expression);
      right = std::move(new_constant_expr);
    } else {
      left = std::move(new_constant_expr);
      right = std::move(child_expression);
    }
    changes_made = true;
  }
  return nullptr;
}

}  // namespace duckdb
