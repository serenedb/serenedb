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

#include "iresearch/optimizer/rule/timestamp_comparison.hpp"

#include "iresearch/common/constants.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/optimizer/matcher/type_matcher_id.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

TimeStampComparison::TimeStampComparison(ExpressionRewriter& rewriter)
  : Rule(rewriter), context(rewriter.context) {
  // match on an equality comparison between a timestamp column cast to DATE and
  // a foldable DATE constant
  auto op = std::make_unique<ComparisonExpressionMatcher>();
  op->policy = SetMatcher::Policy::UNORDERED;
  op->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::COMPARE_EQUAL);

  // one side is timestamp cast to date
  auto left = std::make_unique<CastExpressionMatcher>();
  left->type = std::make_unique<TypeMatcherId>(LogicalTypeId::DATE);
  left->matcher = std::make_unique<ExpressionMatcher>();
  left->matcher->expr_class = ExpressionClass::BOUND_COLUMN_REF;
  left->matcher->type =
    std::make_unique<TypeMatcherId>(LogicalTypeId::TIMESTAMP);
  op->matchers.push_back(std::move(left));

  // other side is any foldable DATE constant expression; bottom-up rewriting
  // can fold CAST(VARCHAR AS DATE)
  auto right = std::make_unique<FoldableConstantMatcher>();
  right->type = std::make_unique<TypeMatcherId>(LogicalTypeId::DATE);
  op->matchers.push_back(std::move(right));

  root = std::move(op);
}

static optional_ptr<BoundFunctionExpression> GetTimestampCast(
  Expression& expr) {
  if (!BoundCastExpression::IsCast(expr)) {
    return nullptr;
  }
  auto& cast_expr = downCast<BoundFunctionExpression>(expr);
  if (cast_expr.GetReturnType().id() != LogicalTypeId::DATE) {
    return nullptr;
  }
  if (BoundCastExpression::Child(cast_expr).GetExpressionClass() !=
        ExpressionClass::BOUND_COLUMN_REF ||
      BoundCastExpression::Child(cast_expr).GetReturnType().id() !=
        LogicalTypeId::TIMESTAMP) {
    return nullptr;
  }
  return &cast_expr;
}

static Value DateToTimestampValue(date_t date, dtime_t time) {
  if (date == date_t::infinity()) {
    return Value::TIMESTAMP(timestamp_t::infinity());
  } else if (date == date_t::ninfinity()) {
    return Value::TIMESTAMP(timestamp_t::ninfinity());
  }
  return Value::TIMESTAMP(date, time);
}

std::unique_ptr<Expression> TimeStampComparison::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& comparison = downCast<BoundFunctionExpression>(bindings[0].get());
  D_ASSERT(comparison.GetChildren().size() == 2);

  optional_ptr<BoundFunctionExpression> cast_expr;
  Expression* constant_expr = nullptr;
  for (auto& child : comparison.GetChildren()) {
    if (auto timestamp_cast = GetTimestampCast(*child)) {
      cast_expr = timestamp_cast;
    } else if (child->IsFoldable() &&
               child->GetReturnType().id() == LogicalTypeId::DATE) {
      constant_expr = child.get();
    }
  }
  if (!cast_expr || !constant_expr) {
    return nullptr;
  }

  auto cast_constant = constant_expr->Copy();
  auto cast_columnref = BoundCastExpression::Child(*cast_expr).Copy();
  auto new_expr = std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND);

  Value result;
  if (ExpressionExecutor::TryEvaluateFoldable(context, *cast_constant,
                                              result)) {
    D_ASSERT(result.type() == LogicalType::DATE);
    auto original_val = result.GetValue<duckdb::date_t>();
    auto no_seconds = dtime_t(0);

    // original date as timestamp with no seconds
    auto original_val_ts = DateToTimestampValue(original_val, no_seconds);
    auto original_val_for_comparison =
      std::make_unique<BoundConstantExpression>(original_val_ts);

    if (!original_val.IsFinite()) {
      auto column_copy = cast_columnref->Copy();
      auto eq_expr = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_EQUAL, std::move(column_copy),
        std::move(original_val_for_comparison));
      new_expr->GetChildrenMutable().push_back(std::move(eq_expr));
      return std::move(new_expr);
    }

    // add one day and validate the new date
    // code is inspired by AddOperator::Operation(date_t left, int32_t right).
    // The function wasn't used directly since it throws errors that I cannot
    // catch here.

    auto date_t_copy = result.GetValue<duckdb::date_t>();
    date_t date_t_result;
    // attempt to add 1 day
    if (!TryAddOperator::Operation<date_t, int32_t, date_t>(date_t_copy, 1,
                                                            date_t_result)) {
      // don't rewrite the expression and let the expression executor handle the
      // invalid date
      return nullptr;
    }

    auto result_as_val = Value::DATE(date_t_result);
    auto original_val_plus_on_date_ts =
      Value::TIMESTAMP(result_as_val.GetValue<timestamp_t>());

    auto val_for_comparison =
      std::make_unique<BoundConstantExpression>(original_val_plus_on_date_ts);

    auto left_copy = cast_columnref->Copy();
    auto right_copy = cast_columnref->Copy();
    auto lt_eq_expr = BoundComparisonExpression::Create(
      ExpressionType::COMPARE_LESSTHAN, std::move(right_copy),
      std::move(val_for_comparison));
    auto gt_eq_expr = BoundComparisonExpression::Create(
      ExpressionType::COMPARE_GREATERTHANOREQUALTO, std::move(left_copy),
      std::move(original_val_for_comparison));
    new_expr->GetChildrenMutable().push_back(std::move(gt_eq_expr));
    new_expr->GetChildrenMutable().push_back(std::move(lt_eq_expr));
    return std::move(new_expr);
  }
  return nullptr;
}

}  // namespace duckdb
