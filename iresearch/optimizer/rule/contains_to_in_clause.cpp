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

#include "iresearch/optimizer/rule/contains_to_in_clause.hpp"

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

ContainsToInClauseRule::ContainsToInClauseRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto func = std::make_unique<FunctionExpressionMatcher>();
  static constexpr std::string_view kFunctions[]{
    "contains", "list_contains", "list_has", "array_contains", "array_has"};
  func->function = std::make_unique<ManyFunctionMatcher>(kFunctions);
  func->matchers.push_back(std::make_unique<FoldableConstantMatcher>());
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->policy = SetMatcher::Policy::ORDERED;
  root = std::move(func);
}

std::unique_ptr<Expression> ContainsToInClauseRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& expr = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& list_arg = expr.GetChildren()[0];
  auto& probe_arg = expr.GetChildren()[1];

  Value list_val;
  if (!ExpressionExecutor::TryEvaluateFoldable(GetContext(), *list_arg,
                                               list_val)) {
    return nullptr;
  }

  // Null list: result is always NULL regardless of the probe value.
  if (list_val.IsNull()) {
    changes_made = true;
    return std::make_unique<BoundConstantExpression>(
      Value(LogicalType::BOOLEAN));
  }

  // For other types (i.e., string/map/struct) leave them alone.
  if (list_val.type().id() != LogicalTypeId::LIST) {
    return nullptr;
  }

  // Collect non-NULL elements from the list.
  const auto& child_type = ListType::GetChildType(list_val.type());
  std::vector<Value> non_null_elements;
  for (const auto& elem : ListValue::GetChildren(list_val)) {
    if (!elem.IsNull()) {
      non_null_elements.emplace_back(elem.DefaultCastAs(child_type));
    }
  }

  // No non-NULL elements: never contains any value.
  if (non_null_elements.empty()) {
    changes_made = true;
    return ExpressionRewriter::ConstantOrNull(GetContext(), probe_arg->Copy(),
                                              Value::BOOLEAN(false));
  }

  // Fully constant probe: let constant folding handle it.
  if (probe_arg->IsFoldable()) {
    return nullptr;
  }

  auto in_expr = std::make_unique<BoundOperatorExpression>(
    ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
  in_expr->GetChildrenMutable().push_back(probe_arg->Copy());
  for (auto& v : non_null_elements) {
    in_expr->GetChildrenMutable().push_back(
      std::make_unique<BoundConstantExpression>(std::move(v)));
  }
  changes_made = true;
  return std::move(in_expr);
}

}  // namespace duckdb
