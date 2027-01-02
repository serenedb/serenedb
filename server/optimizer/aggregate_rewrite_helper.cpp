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

#include "server/optimizer/aggregate_rewrite_helper.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/aggregate_key.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/projection.hpp"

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
  return ColumnBinding::IndexOf(
    bindings, downCast<BoundColumnRefExpression>(expression).Binding());
}

std::unique_ptr<Expression> AggregateRewriteHelper::CopyAndRebind(
  const Expression& expr,
  const column_binding_map_t<ColumnBinding>& replacement_map) {
  auto result = expr.Copy();
  RebindColumns(result, replacement_map);
  return result;
}

using Staged = AggregateRewriteHelper::Staged;

static bool IsStaged(const std::unique_ptr<Expression>& expr,
                     const Staged staged) {
  return expr &&
         (expr->IsVolatile() ||
          (staged == Staged::COMPUTED && !expr->IsFoldable() &&
           expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF));
}

static void ForEachInput(LogicalAggregate& aggr, const Staged staged,
                         ClientContext* context, auto&& visit) {
  for (auto& group : aggr.groups) {
    visit(group, staged);
  }
  for (auto& expr : aggr.expressions) {
    auto& aggregate = downCast<BoundAggregateExpression>(*expr);
    const auto of_arguments = aggregate.GetFilter() ? Staged::VOLATILE : staged;
    auto& arguments = aggregate.GetChildrenMutable();
    auto* key =
      context ? VolatileAggregateKey(aggregate.Function(), arguments) : nullptr;
    for (auto& child_expr : arguments) {
      if (&child_expr == key) {
        child_expr =
          BindAggregateKey(*context, aggregate.Function(), *arguments.front());
      } else {
        visit(child_expr, of_arguments);
      }
    }
    if (aggregate.GetOrderBys()) {
      for (auto& order : aggregate.GetOrderBysMutable()->orders) {
        visit(order.expression, of_arguments);
      }
    }
    visit(aggregate.GetFilterMutable(), staged);
  }
}

void AggregateRewriteHelper::StageAggregateInputs(
  Optimizer& optimizer, LogicalAggregate& aggr,
  std::unique_ptr<LogicalOperator>& child, const Staged staged) {
  // Branching rewrites must not multiply the evaluation of aggregate inputs.
  bool stages_any = false;
  ForEachInput(aggr, staged, nullptr, [&](auto& expr, const Staged condition) {
    stages_any |= IsStaged(expr, condition);
  });
  if (!stages_any) {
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

  expression_map_t<idx_t> columns;
  const auto project = [&](auto& expr, const Staged condition) {
    if (!IsStaged(expr, condition)) {
      return;
    }
    auto column_index = projection->expressions.size();
    if (!expr->IsVolatile()) {
      column_index =
        columns.try_emplace(ExpressionKey(*expr), column_index).first->second;
    }
    auto return_type = expr->GetReturnType();
    if (column_index == projection->expressions.size()) {
      projection->expressions.push_back(std::move(expr));
    }
    expr = std::make_unique<BoundColumnRefExpression>(
      std::move(return_type),
      ColumnBinding(projection_index, ProjectionIndex(column_index)));
  };
  ForEachInput(aggr, staged, &optimizer.GetContext(), project);

  RebindColumns(aggr, projection_replacements);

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
