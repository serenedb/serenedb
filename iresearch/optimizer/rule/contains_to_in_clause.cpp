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

#include <absl/algorithm/container.h>

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<Expression> ContainsToInClauseRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& expr = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& list_arg = expr.GetChildren()[0];
  auto& probe_arg = expr.GetChildren()[1];

  Value list_val;
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, *list_arg,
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

  const auto& elements = ListValue::GetChildren(list_val);
  if (absl::c_all_of(elements,
                     [](const Value& elem) { return elem.IsNull(); })) {
    changes_made = true;
    return ExpressionRewriter::ConstantOrNull(
      rewriter.context, probe_arg->Copy(), Value::BOOLEAN(false));
  }

  // Fully constant probe: let constant folding handle it.
  if (probe_arg->IsFoldable()) {
    return nullptr;
  }

  auto in_expr = std::make_unique<BoundOperatorExpression>(
    ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
  auto& children = in_expr->GetChildrenMutable();
  children.reserve(elements.size() + 1);
  children.push_back(probe_arg->Copy());
  const auto& child_type = ListType::GetChildType(list_val.type());
  for (const auto& elem : elements) {
    if (!elem.IsNull()) {
      children.push_back(std::make_unique<BoundConstantExpression>(
        elem.type() == child_type ? elem : elem.DefaultCastAs(child_type)));
    }
  }
  changes_made = true;
  return std::move(in_expr);
}

}  // namespace duckdb
