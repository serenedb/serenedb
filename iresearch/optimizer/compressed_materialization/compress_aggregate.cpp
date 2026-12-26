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

#include "iresearch/optimizer/compressed_materialization.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void CompressedMaterialization::CompressAggregate(
  std::unique_ptr<LogicalOperator>& op) {
  auto& aggregate = downCast<LogicalAggregate>(*op);
  const auto filtered_group = aggregate.group_limit.FilterColumn();
  const auto split_group = aggregate.group_limit.split_column;
  auto& groups = aggregate.groups;
  column_binding_map_t<idx_t> colref_groups;
  for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
    if (groups[group_idx]->GetExpressionType() ==
          ExpressionType::BOUND_COLUMN_REF &&
        !colref_groups
           .emplace(
             downCast<BoundColumnRefExpression>(*groups[group_idx]).Binding(),
             group_idx)
           .second) {
      return;  // Duplicate group - don't compress
    }
  }
  auto& group_stats = aggregate.group_stats;

  // No need to compress if there are no groups/stats
  if (groups.empty() || group_stats.empty()) {
    return;
  }
  D_ASSERT(groups.size() == group_stats.size());

  const auto bindings_out = aggregate.GetColumnBindings();
  auto keep = [&](idx_t group_idx) {
    return bucketed_groups.contains(bindings_out[group_idx]) ||
           (filtered_group.IsValid() &&
            filtered_group.GetIndex() == group_idx) ||
           (split_group.IsValid() && split_group.GetIndex() == group_idx);
  };
  column_binding_set_t referenced_bindings;
  for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
    const auto& group_expr = *groups[group_idx];
    if (group_expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
        keep(group_idx)) {
      GetReferencedBindings(group_expr, referenced_bindings);
    }
  }

  // Anything referenced in the aggregate functions is also excluded
  for (idx_t expr_idx = 0; expr_idx < aggregate.expressions.size();
       expr_idx++) {
    const auto& expr = *aggregate.expressions[expr_idx];
    D_ASSERT(expr.GetExpressionType() == ExpressionType::BOUND_AGGREGATE);
    const auto& aggr_expr = downCast<BoundAggregateExpression>(expr);
    for (const auto& child : aggr_expr.GetChildren()) {
      GetReferencedBindings(*child, referenced_bindings);
    }
    if (aggr_expr.GetFilter()) {
      GetReferencedBindings(*aggr_expr.GetFilter(), referenced_bindings);
    }
    if (aggr_expr.GetOrderBys()) {
      const auto exported =
        aggr_expr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT;
      for (const auto& order : aggr_expr.GetOrderBys()->orders) {
        const auto& order_expr = *order.expression;
        if (exported || order_expr.GetExpressionType() !=
                          ExpressionType::BOUND_COLUMN_REF) {
          GetReferencedBindings(order_expr, referenced_bindings);
        }
      }
    }
  }

  CompressedMaterializationInfo info(*op, {}, {});
  for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
    auto& group_expr = groups[group_idx];
    if (keep(group_idx) ||
        (group_expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
         referenced_bindings.contains(
           downCast<BoundColumnRefExpression>(*group_expr).Binding()))) {
      continue;
    }
    optional_ptr<BaseStatistics> stats = GetVariantWrapperStats(*group_expr);
    auto compress_expr =
      stats ? GetCompressExpression(group_expr->Copy(), *stats) : nullptr;
    if (!compress_expr) {
      stats = group_stats[group_idx].get();
      compress_expr =
        stats ? GetCompressExpression(group_expr->Copy(), *stats) : nullptr;
    }
    if (!compress_expr) {
      continue;
    }
    CMBindingInfo binding_info(bindings_out[group_idx],
                               group_expr->GetReturnType());
    binding_info.materialization_type = compress_expr->materialization_type;
    binding_info.stats = stats->ToUnique();
    info.binding_map.emplace(bindings_out[group_idx], std::move(binding_info));
    if (group_expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
        !CompressIntoChildProjection(
          *op, downCast<BoundColumnRefExpression>(*group_expr).Binding(),
          *compress_expr)) {
      group_expr = std::move(compress_expr->expression);
    }
    group_stats[group_idx] = std::move(compress_expr->stats);
    statistics_map[bindings_out[group_idx]] =
      group_stats[group_idx]->ToUnique();
  }
  for (auto& expression : aggregate.expressions) {
    auto& order_bys =
      downCast<BoundAggregateExpression>(*expression).GetOrderBysMutable();
    if (!order_bys) {
      continue;
    }
    for (auto& order : order_bys->orders) {
      auto& key = order.expression;
      if (key->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
        continue;
      }
      const auto binding = downCast<BoundColumnRefExpression>(*key).Binding();
      const auto group = colref_groups.find(binding);
      if (group != colref_groups.end()) {
        key = groups[group->second]->Copy();
        continue;
      }
      const auto stats = statistics_map.find(binding);
      auto compress_expr =
        stats == statistics_map.end() || referenced_bindings.contains(binding)
          ? nullptr
          : GetCompressExpression(key->Copy(), *stats->second);
      if (!compress_expr) {
        continue;
      }
      if (CompressIntoChildProjection(aggregate, binding, *compress_expr)) {
        referenced_bindings.insert(binding);
      } else {
        key = std::move(compress_expr->expression);
      }
    }
  }
  if (!info.binding_map.empty()) {
    CreateDecompressProjection(op, info);
  }
}

}  // namespace duckdb
