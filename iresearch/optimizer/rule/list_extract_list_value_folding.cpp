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

#include "iresearch/optimizer/rule/list_extract_list_value_folding.hpp"

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

ListExtractListValueFoldingRule::ListExtractListValueFoldingRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto func = std::make_unique<FunctionExpressionMatcher>();
  static constexpr std::string_view kFunctions[]{"list_extract",
                                                 "array_extract"};
  func->function = std::make_unique<ManyFunctionMatcher>(kFunctions);
  func->policy = SetMatcher::Policy::ORDERED;
  auto list = std::make_unique<FunctionExpressionMatcher>();
  list->function = std::make_unique<SpecificFunctionMatcher>("list_value");
  list->policy = SetMatcher::Policy::SOME;
  func->matchers.push_back(std::move(list));
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  root = std::move(func);
}

std::unique_ptr<Expression> ListExtractListValueFoldingRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& extract = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& list = downCast<BoundFunctionExpression>(bindings[1].get());
  auto& index_expr = bindings[2].get();
  if (!index_expr.IsFoldable()) {
    return nullptr;
  }
  Value index;
  if (!ExpressionExecutor::TryEvaluateFoldable(GetContext(), index_expr,
                                               index) ||
      index.IsNull() || index.type().id() != LogicalTypeId::BIGINT) {
    return nullptr;
  }
  const auto offset = BigIntValue::Get(index);
  auto& elements = list.GetChildrenMutable();
  const auto length = static_cast<int64_t>(elements.size());
  idx_t position;
  if (offset > 0 && offset <= length) {
    position = static_cast<idx_t>(offset - 1);
  } else if (offset < 0 && offset >= -length) {
    position = static_cast<idx_t>(length + offset);
  } else {
    return nullptr;
  }
  for (idx_t i = 0; i < elements.size(); i++) {
    if (i != position && elements[i]->IsVolatile()) {
      return nullptr;
    }
  }
  return BoundCastExpression::AddCastToType(
    GetContext(), std::move(elements[position]), extract.GetReturnType());
}

}  // namespace duckdb
