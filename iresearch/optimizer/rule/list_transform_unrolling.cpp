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

#include "iresearch/optimizer/rule/list_transform_unrolling.hpp"

#include <absl/algorithm/container.h>

#include <span>

#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

bool IsConstantExtract(optional_ptr<Expression> parent) {
  if (!parent ||
      parent->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& extract = downCast<BoundFunctionExpression>(*parent);
  auto& name = extract.Function().GetName();
  return (name == "list_extract" || name == "array_extract") &&
         extract.GetChildren()[1]->IsFoldable();
}

}  // namespace

ListTransformUnrollingRule::ListTransformUnrollingRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto func = std::make_unique<FunctionExpressionMatcher>();
  static constexpr std::string_view kFunctions[]{
    "list_transform", "array_transform", "list_apply", "array_apply", "apply"};
  func->function = std::make_unique<ManyFunctionMatcher>(kFunctions);
  func->policy = SetMatcher::Policy::SOME;
  root = std::move(func);
}

std::unique_ptr<Expression> ListTransformUnrollingRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& transform = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& children = transform.GetChildrenMutable();
  if (children[0]->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& list = downCast<BoundFunctionExpression>(*children[0]);
  auto& elements = list.GetChildrenMutable();
  if (list.Function().GetName() != "list_value" || elements.empty() ||
      (elements.size() != 1 && !IsConstantExtract(rewriter.CurrentParent()))) {
    return nullptr;
  }
  const auto can_throw = [](const std::unique_ptr<Expression>& argument) {
    return argument->CanThrow();
  };
  if (ExpressionIterator::CapturesErrors(
        *downCast<BoundLambdaExpression>(*children[1]).LambdaExpr()) &&
      (absl::c_any_of(elements, can_throw) ||
       absl::c_any_of(std::span{children}.subspan(2), can_throw))) {
    return nullptr;
  }
  auto& bind_data = downCast<ListLambdaBindData>(*transform.BindInfo());
  std::vector<std::unique_ptr<Expression>> results;
  results.reserve(elements.size());
  for (idx_t i = 0; i < elements.size(); i++) {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(children[1]->Copy());
    arguments.push_back(std::move(elements[i]));
    if (bind_data.has_index) {
      arguments.push_back(std::make_unique<BoundConstantExpression>(
        Value::BIGINT(NumericCast<int64_t>(i + 1))));
    }
    auto invoke = BindBuiltinScalarFunction(GetContext(), InvokeFun::Name,
                                            std::move(arguments));
    for (idx_t extra = 2; extra < children.size(); extra++) {
      invoke->GetChildrenMutable().push_back(children[extra]->Copy());
    }
    results.push_back(std::move(invoke));
  }
  auto result =
    BindBuiltinScalarFunction(GetContext(), "list_value", std::move(results));
  D_ASSERT(result->GetReturnType() == transform.GetReturnType());
  return std::move(result);
}

}  // namespace duckdb
