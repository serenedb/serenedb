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

#include "iresearch/optimizer/aggregate_rewrite_helper.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

optional_idx AggregateRewriteHelper::GetDirectReferenceIndex(
  const Expression& expression, LogicalOperator& input) {
  auto bindings = input.GetColumnBindings();
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    auto index = downCast<BoundReferenceExpression>(expression).Index();
    return index < bindings.size() ? optional_idx(index) : optional_idx();
  }
  if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
    return optional_idx();
  }
  auto binding = downCast<BoundColumnRefExpression>(expression).Binding();
  for (idx_t index = 0; index < bindings.size(); index++) {
    if (bindings[index] == binding) {
      return optional_idx(index);
    }
  }
  return optional_idx();
}

std::vector<Identifier> AggregateRewriteHelper::GenerateColumnNames(
  std::string_view prefix, idx_t column_count) {
  std::vector<Identifier> result;
  result.reserve(column_count);
  for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
    result.emplace_back(absl::StrCat(prefix, "_", col_idx));
  }
  return result;
}

static void RebindExpression(
  std::unique_ptr<Expression>& expr,
  const column_binding_map_t<ColumnBinding>& replacement_map) {
  if (!expr || replacement_map.empty()) {
    return;
  }
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    expr, [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>&) {
      auto entry = replacement_map.find(colref.Binding());
      if (entry != replacement_map.end()) {
        colref.BindingMutable() = entry->second;
      }
    });
}

std::unique_ptr<Expression> AggregateRewriteHelper::CopyAndRebind(
  const Expression& expr,
  const column_binding_map_t<ColumnBinding>& replacement_map) {
  auto result = expr.Copy();
  RebindExpression(result, replacement_map);
  return result;
}

static void StageVolatileExpression(
  std::unique_ptr<Expression>& expr, TableIndex projection_index,
  std::vector<std::unique_ptr<Expression>>& projection_expressions) {
  if (!expr || !expr->IsVolatile()) {
    return;
  }
  auto return_type = expr->GetReturnType();
  const auto column_index = projection_expressions.size();
  projection_expressions.push_back(std::move(expr));
  expr = std::make_unique<BoundColumnRefExpression>(
    return_type,
    ColumnBinding(projection_index, ProjectionIndex(column_index)));
}

static void StageVolatileOrder(
  std::unique_ptr<Expression>& expr, TableIndex projection_index,
  std::vector<std::unique_ptr<Expression>>& projection_expressions,
  idx_t arguments_begin, idx_t arguments_end) {
  for (idx_t column_index = arguments_begin; column_index < arguments_end;
       column_index++) {
    if (projection_expressions[column_index]->Equals(*expr)) {
      expr = std::make_unique<BoundColumnRefExpression>(
        expr->GetReturnType(),
        ColumnBinding(projection_index, ProjectionIndex(column_index)));
      return;
    }
  }
  StageVolatileExpression(expr, projection_index, projection_expressions);
}

void AggregateRewriteHelper::StageVolatileAggregateInputs(
  Optimizer& optimizer, LogicalAggregate& aggr,
  std::unique_ptr<LogicalOperator>& child) {
  // Branching rewrites must not multiply the evaluation of volatile aggregate
  // inputs.
  bool has_volatile_input = false;
  for (auto& group : aggr.groups) {
    has_volatile_input |= group->IsVolatile();
  }
  for (auto& expr : aggr.expressions) {
    has_volatile_input |= expr->IsVolatile();
  }
  if (!has_volatile_input) {
    return;
  }

  auto child_bindings = child->GetColumnBindings();
  auto projection_index = optimizer.binder.GenerateTableIndex();
  auto projection =
    LogicalProjection::CreateIdentity(projection_index, std::move(child));

  column_binding_map_t<ColumnBinding> projection_replacements;
  for (idx_t col_idx = 0; col_idx < child_bindings.size(); col_idx++) {
    projection_replacements[child_bindings[col_idx]] =
      ColumnBinding(projection_index, ProjectionIndex(col_idx));
  }

  for (auto& group : aggr.groups) {
    StageVolatileExpression(group, projection_index, projection->expressions);
  }
  for (auto& expr : aggr.expressions) {
    auto& aggregate = downCast<BoundAggregateExpression>(*expr);
    const auto arguments_begin = projection->expressions.size();
    for (auto& child_expr : aggregate.GetChildrenMutable()) {
      StageVolatileExpression(child_expr, projection_index,
                              projection->expressions);
    }
    const auto arguments_end = projection->expressions.size();
    if (aggregate.GetOrderBys()) {
      for (auto& order : aggregate.GetOrderBysMutable()->orders) {
        StageVolatileOrder(order.expression, projection_index,
                           projection->expressions, arguments_begin,
                           arguments_end);
      }
    }
    StageVolatileExpression(aggregate.GetFilterMutable(), projection_index,
                            projection->expressions);
  }

  for (auto& group : aggr.groups) {
    RebindExpression(group, projection_replacements);
  }
  for (auto& expr : aggr.expressions) {
    RebindExpression(expr, projection_replacements);
  }

  child = std::move(projection);
}

std::unique_ptr<LogicalOperator> AggregateRewriteHelper::CreateCTERef(
  Optimizer& optimizer, TableIndex cte_index,
  const std::vector<LogicalType>& input_types,
  const std::vector<Identifier>& input_names,
  const std::vector<ColumnBinding>& input_bindings,
  column_binding_map_t<ColumnBinding>& replacement_map) {
  auto cte_ref_index = optimizer.binder.GenerateTableIndex();
  for (idx_t col_idx = 0; col_idx < input_bindings.size(); col_idx++) {
    replacement_map[input_bindings[col_idx]] =
      ColumnBinding(cte_ref_index, ProjectionIndex(col_idx));
  }
  return std::make_unique<LogicalCTERef>(cte_ref_index, cte_index, input_types,
                                         input_names);
}

}  // namespace duckdb
