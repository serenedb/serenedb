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

#include "server/optimizer/rule/concat_flattening.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/binder.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"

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
  stack.emplace_back(expr);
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
      stack.emplace_back(children[i - 1]);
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
  return Rebind(rewriter.context, concat, std::move(operands));
}

std::unique_ptr<Expression> ConcatFlatteningRule::Rebind(
  ClientContext& context, const BoundFunctionExpression& concat,
  std::vector<std::unique_ptr<Expression>> operands) {
  const auto& type = concat.GetReturnType();
  auto result = FunctionBinder{context}.BindScalarFunction(
    concat.Function().GetDefinition(), std::move(operands), true);
  if (result->GetReturnType() != type) {
    return BoundCastExpression::AddCastToType(context, std::move(result), type);
  }
  result->SetReturnType(type);
  return result;
}

}  // namespace duckdb
