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

#include "iresearch/optimizer/rule/empty_needle_removal.hpp"

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/rule/concat_flattening.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool IsEmptyString(ClientContext& context, Expression& expr) {
  if (!expr.IsFoldable()) {
    return false;
  }
  Value value;
  return ExpressionExecutor::TryEvaluateFoldable(context, expr, value) &&
         !value.IsNull() && value.type().id() == LogicalTypeId::VARCHAR &&
         StringValue::Get(value).empty();
}

static std::unique_ptr<Expression> TryRemoveEmptyStringConcat(
  ClientContext& context, BoundFunctionExpression& root) {
  if (root.GetReturnType().id() != LogicalTypeId::VARCHAR) {
    return nullptr;
  }
  auto& children = root.GetChildrenMutable();
  std::vector<bool> empty(children.size());
  idx_t empty_count = 0;
  for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
    empty[child_idx] = IsEmptyString(context, *children[child_idx]);
    empty_count += empty[child_idx];
  }
  if (empty_count == 0 || empty_count == children.size()) {
    return nullptr;
  }
  std::vector<std::unique_ptr<Expression>> remaining;
  for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
    if (!empty[child_idx]) {
      remaining.push_back(std::move(children[child_idx]));
    }
  }
  if (remaining.size() == 1) {
    return Expression::PreserveReturnType(root.GetReturnType(),
                                          std::move(remaining[0]));
  }
  FunctionBinder binder(context);
  auto result = binder.BindScalarFunction(
    root.Function().GetDefinition(), std::move(remaining), root.IsOperator());
  if (result->GetReturnType() != root.GetReturnType()) {
    return BoundCastExpression::AddCastToType(context, std::move(result),
                                              root.GetReturnType());
  }
  return result;
}

EmptyNeedleRemovalRule::EmptyNeedleRemovalRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // match on a FunctionExpression that has a foldable ConstantExpression
  auto func = std::make_unique<FunctionExpressionMatcher>();
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->policy = SetMatcher::Policy::SOME;

  static constexpr std::string_view kFunctions[]{"prefix", "contains", "suffix",
                                                 "||"};
  func->function = std::make_unique<ManyFunctionMatcher>(kFunctions);
  root = std::move(func);
}

std::unique_ptr<Expression> EmptyNeedleRemovalRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  if (root.Function().GetName() == "||") {
    if (!ConcatFlatteningRule::IsConcatOperator(root)) {
      return nullptr;
    }
    return TryRemoveEmptyStringConcat(GetContext(), root);
  }
  D_ASSERT(root.GetChildren().size() == 2);
  auto& prefix_expr = bindings[2].get();

  // the constant_expr is a scalar expression that we have to fold
  if (!prefix_expr.IsFoldable()) {
    return nullptr;
  }
  D_ASSERT(root.GetReturnType().id() == LogicalTypeId::BOOLEAN);

  Value prefix_value;
  if (!ExpressionExecutor::TryEvaluateFoldable(GetContext(), prefix_expr,
                                               prefix_value)) {
    return nullptr;
  }

  if (prefix_value.IsNull()) {
    return std::make_unique<BoundConstantExpression>(
      Value(LogicalType::BOOLEAN));
  }

  D_ASSERT(prefix_value.type() == prefix_expr.GetReturnType());
  if (prefix_value.type().InternalType() != PhysicalType::VARCHAR) {
    return nullptr;
  }
  auto& needle_string = StringValue::Get(prefix_value);

  // PREFIX('xyz', '') is TRUE
  // PREFIX(NULL, '') is NULL
  // so rewrite PREFIX(x, '') to TRUE_OR_NULL(x)
  if (needle_string.empty()) {
    return ExpressionRewriter::ConstantOrNull(
      GetContext(), std::move(root.GetChildrenMutable()[0]),
      Value::BOOLEAN(true));
  }
  return nullptr;
}

NoopReplaceRemovalRule::NoopReplaceRemovalRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto func = std::make_unique<FunctionExpressionMatcher>();
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->policy = SetMatcher::Policy::ORDERED;
  func->function = std::make_unique<SpecificFunctionMatcher>("replace");
  root = std::move(func);
}

std::unique_ptr<Expression> NoopReplaceRemovalRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  D_ASSERT(root.GetChildren().size() == 3);
  auto& needle_expr = bindings[2].get();
  auto& replacement_expr = bindings[3].get();
  if (!needle_expr.IsFoldable() || !replacement_expr.IsFoldable()) {
    return nullptr;
  }

  Value needle;
  Value replacement;
  if (!ExpressionExecutor::TryEvaluateFoldable(GetContext(), needle_expr,
                                               needle) ||
      !ExpressionExecutor::TryEvaluateFoldable(GetContext(), replacement_expr,
                                               replacement)) {
    return nullptr;
  }
  if (needle.IsNull() || replacement.IsNull() ||
      needle.type().id() != LogicalTypeId::VARCHAR ||
      replacement.type().id() != LogicalTypeId::VARCHAR) {
    return nullptr;
  }
  if (StringValue::Get(needle) != StringValue::Get(replacement)) {
    return nullptr;
  }
  return Expression::PreserveReturnType(
    root.GetReturnType(), std::move(root.GetChildrenMutable()[0]));
}

}  // namespace duckdb
