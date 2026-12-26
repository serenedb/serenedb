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

bool IsConcatOperator(const Expression& expr, const LogicalType& type) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
      expr.GetReturnType() != type) {
    return false;
  }
  return ConcatFlatteningRule::IsConcatOperator(
    downCast<BoundFunctionExpression>(expr));
}

class ConcatChainRootMatcher : public ExpressionMatcher {
 public:
  explicit ConcatChainRootMatcher(ExpressionRewriter& rewriter)
    : rewriter(rewriter) {}

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) override {
    auto& type = expr.GetReturnType();
    if (!IsConcatOperator(expr, type)) {
      return false;
    }
    auto parent = rewriter.CurrentParent();
    if (parent && IsConcatOperator(*parent, type)) {
      return false;
    }
    for (auto& child : downCast<BoundFunctionExpression>(expr).GetChildren()) {
      if (IsConcatOperator(*child, type)) {
        bindings.push_back(expr);
        return true;
      }
    }
    return false;
  }
  bool CanMatch(ExpressionClass expression_class,
                ExpressionType expression_type,
                optional_ptr<const Identifier> function_name) const override {
    return expression_class == ExpressionClass::BOUND_FUNCTION &&
           function_name && *function_name == ConcatOperatorFun::Name;
  }

 private:
  ExpressionRewriter& rewriter;
};

void CollectConcatOperands(std::unique_ptr<Expression>& expr,
                           const LogicalType& type,
                           std::vector<std::unique_ptr<Expression>>& operands) {
  std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> stack;
  stack.push_back(expr);
  while (!stack.empty()) {
    auto& current = stack.back().get();
    stack.pop_back();
    if (!IsConcatOperator(*current, type)) {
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

ConcatFlatteningRule::ConcatFlatteningRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  root = std::make_unique<ConcatChainRootMatcher>(rewriter);
}

std::unique_ptr<Expression> ConcatFlatteningRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& concat = downCast<BoundFunctionExpression>(bindings[0].get());
  auto type = concat.GetReturnType();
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
  return result;
}

}  // namespace duckdb
