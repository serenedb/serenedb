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

#include "iresearch/optimizer/rule/concat_flattening.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

bool ConcatFlatteningRule::IsConcatOperator(
  const BoundFunctionExpression& function) {
  static const auto concat_bind =
    ConcatOperatorFun::GetFunction().GetBindCallback();
  auto& definition = function.Function().GetDefinition();
  return function.IsOperator() && definition &&
         definition->GetBindCallback() == concat_bind;
}

namespace {

bool IsConcatOf(const Expression& expr, const LogicalType& type) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
      expr.GetReturnType() != type) {
    return false;
  }
  return ConcatFlatteningRule::IsConcatOperator(
    downCast<BoundFunctionExpression>(expr));
}

void CollectConcatOperands(std::unique_ptr<Expression>& expr,
                           const LogicalType& type,
                           std::vector<std::unique_ptr<Expression>>& operands) {
  std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> stack;
  stack.push_back(expr);
  while (!stack.empty()) {
    auto& current = stack.back().get();
    stack.pop_back();
    if (!IsConcatOf(*current, type)) {
      operands.push_back(std::move(current));
      continue;
    }
    auto& children =
      downCast<BoundFunctionExpression>(*current).GetChildrenMutable();
    for (idx_t i = children.size(); i > 0; i--) {
      stack.push_back(children[i - 1]);
    }
  }
}

}  // namespace

std::unique_ptr<Expression> ConcatFlatteningRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& concat = downCast<BoundFunctionExpression>(bindings[0].get());
  auto type = concat.GetReturnType();
  const auto is_concat = [&](const auto& expr) {
    return expr && IsConcatOf(*expr, type);
  };
  if (type.id() == LogicalTypeId::BIT || !IsConcatOf(concat, type) ||
      is_concat(rewriter.CurrentParent()) ||
      absl::c_none_of(concat.GetChildren(), is_concat)) {
    return nullptr;
  }
  std::vector<std::unique_ptr<Expression>> operands;
  for (auto& child : concat.GetChildrenMutable()) {
    CollectConcatOperands(child, type, operands);
  }
  FunctionBinder binder(rewriter.context);
  auto result = binder.BindScalarFunction(concat.Function().GetDefinition(),
                                          std::move(operands), true);
  if (result->GetReturnType() != type) {
    return BoundCastExpression::AddCastToType(rewriter.context,
                                              std::move(result), type);
  }
  result->SetReturnType(std::move(type));
  return result;
}

}  // namespace duckdb
