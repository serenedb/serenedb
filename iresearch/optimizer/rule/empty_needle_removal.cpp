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

#include <absl/algorithm/container.h>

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
namespace {

bool IsEmptyString(ClientContext& context, const Expression& expr) {
  if (!expr.IsFoldable()) {
    return false;
  }
  Value value;
  return ExpressionExecutor::TryEvaluateFoldable(context, expr, value) &&
         !value.IsNull() && value.type().id() == LogicalTypeId::VARCHAR &&
         StringValue::Get(value).empty();
}

}  // namespace

std::unique_ptr<Expression> EmptyNeedleRemovalRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  Value needle;
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context,
                                               bindings[2].get(), needle)) {
    return nullptr;
  }
  if (needle.IsNull()) {
    return std::make_unique<BoundConstantExpression>(
      Value(LogicalType::BOOLEAN));
  }
  if (!StringValue::Get(needle).empty()) {
    return nullptr;
  }
  // PREFIX('xyz', '') is TRUE
  // PREFIX(NULL, '') is NULL
  // so rewrite PREFIX(x, '') to TRUE_OR_NULL(x)
  return ExpressionRewriter::ConstantOrNull(
    rewriter.context, std::move(root.GetChildrenMutable()[0]),
    Value::BOOLEAN(true));
}

std::unique_ptr<Expression> EmptyConcatRemovalRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  if (!ConcatFlatteningRule::IsConcatOperator(root)) {
    return nullptr;
  }
  auto& operands = root.GetChildrenMutable();
  const auto is_empty = [&](const std::unique_ptr<Expression>& operand) {
    return IsEmptyString(rewriter.context, *operand);
  };
  const auto empty = static_cast<size_t>(absl::c_count_if(operands, is_empty));
  if (empty == 0 || empty == operands.size()) {
    return nullptr;
  }
  std::erase_if(operands, is_empty);
  const auto& type = root.GetReturnType();
  if (operands.size() == 1) {
    return Expression::PreserveReturnType(type, std::move(operands[0]));
  }
  FunctionBinder binder(rewriter.context);
  auto result = binder.BindScalarFunction(
    root.Function().GetDefinition(), std::move(operands), root.IsOperator());
  if (result->GetReturnType() != type) {
    return BoundCastExpression::AddCastToType(rewriter.context,
                                              std::move(result), type);
  }
  return result;
}

std::unique_ptr<Expression> NoopReplaceRemovalRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  D_ASSERT(root.GetChildren().size() == 3);
  auto& needle_expr = bindings[2].get();
  auto& replacement_expr = bindings[3].get();
  if (!needle_expr.IsFoldable() || !replacement_expr.IsFoldable()) {
    return nullptr;
  }

  Value needle;
  Value replacement;
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, needle_expr,
                                               needle) ||
      !ExpressionExecutor::TryEvaluateFoldable(rewriter.context,
                                               replacement_expr, replacement)) {
    return nullptr;
  }
  if (needle.IsNull() || replacement.IsNull() ||
      StringValue::Get(needle) != StringValue::Get(replacement)) {
    return nullptr;
  }
  return Expression::PreserveReturnType(
    root.GetReturnType(), std::move(root.GetChildrenMutable()[0]));
}

}  // namespace duckdb
