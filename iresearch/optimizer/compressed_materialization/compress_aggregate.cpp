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

#include <absl/algorithm/container.h>

#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/optimizer/compressed_materialization.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static optional_ptr<const BoundColumnRefExpression> CarriedColumn(
  const BoundAggregateExpression& aggregate) {
  if (aggregate.Function().GetName() != FirstFun::Name ||
      aggregate.GetAggregateType() != AggregateType::NON_DISTINCT ||
      aggregate.StateExportMode() != AggregateStateExportMode::NONE ||
      aggregate.GetOrderBys() ||
      aggregate.GetChildren()[0]->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {
    return nullptr;
  }
  return downCast<BoundColumnRefExpression>(*aggregate.GetChildren()[0]);
}

static bool IsSortKey(const Expression& expression) {
  return expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
         downCast<BoundFunctionExpression>(expression).Function().GetName() ==
           "create_sort_key";
}

static bool OrdersBySortKey(const LogicalAggregate& aggregate) {
  return absl::c_any_of(
    aggregate.expressions, [](const std::unique_ptr<Expression>& expression) {
      const auto& children =
        downCast<BoundAggregateExpression>(*expression).GetChildren();
      return children.size() == 2 && IsSortKey(*children[1]);
    });
}

void CompressedMaterialization::PullUpSortKeys(LogicalAggregate& aggregate) {
  if (aggregate.children[0]->type != LogicalOperatorType::LOGICAL_PROJECTION) {
    return;
  }
  auto& projection = downCast<LogicalProjection>(*aggregate.children[0]);
  const auto pass_through = [&](const BoundColumnRefExpression& column) {
    for (idx_t i = 0; i < projection.expressions.size(); i++) {
      if (projection.expressions[i]->Equals(column)) {
        return ColumnBinding(projection.table_index, ProjectionIndex(i));
      }
    }
    const auto stats = statistics_map.find(column.Binding());
    const ColumnBinding result(
      projection.table_index,
      ColumnBinding::PushExpression(projection.expressions, column.Copy()));
    if (stats != statistics_map.end() && stats->second) {
      statistics_map[result] = stats->second->ToUnique();
    }
    return result;
  };
  column_binding_map_t<std::unique_ptr<Expression>> sort_keys;
  for (auto& expression : aggregate.expressions) {
    auto& children =
      downCast<BoundAggregateExpression>(*expression).GetChildrenMutable();
    if (children.size() != 2 ||
        children[1]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      continue;
    }
    const auto binding =
      downCast<BoundColumnRefExpression>(*children[1]).Binding();
    auto sort_key = sort_keys.find(binding);
    if (sort_key == sort_keys.end()) {
      if (!IsSortKey(*projection.expressions[binding.column_index])) {
        continue;
      }
      auto pulled_up = projection.expressions[binding.column_index]->Copy();
      ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
        pulled_up,
        [&](BoundColumnRefExpression& column, std::unique_ptr<Expression>&) {
          column.BindingMutable() = pass_through(column);
        });
      sort_key = sort_keys.emplace(binding, std::move(pulled_up)).first;
    }
    children[1] = sort_key->second->Copy();
  }
  column_binding_set_t still_read;
  for (auto& group : aggregate.groups) {
    GetReferencedBindings(*group, still_read);
  }
  for (auto& expression : aggregate.expressions) {
    GetReferencedBindings(*expression, still_read);
  }
  for (auto& [binding, sort_key] : sort_keys) {
    if (!still_read.contains(binding)) {
      projection.expressions[binding.column_index] =
        std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true));
      statistics_map.erase(binding);
    }
  }

  projection.ResolveOwnTypes();
}

bool CompressedMaterialization::CompressOrderedDistinct(
  std::unique_ptr<LogicalOperator>& op) {
  auto& aggregate = downCast<LogicalAggregate>(*op);
  auto& groups = aggregate.groups;
  auto& group_stats = aggregate.group_stats;
  if (!aggregate.removes_duplicates || group_stats.size() != groups.size() ||
      absl::c_any_of(aggregate.expressions,
                     [](const std::unique_ptr<Expression>& expression) {
                       const auto& function =
                         downCast<BoundAggregateExpression>(*expression);
                       return function.GetFilter() || function.GetOrderBys() ||
                              function.IsDistinct();
                     })) {
    return false;
  }
  PullUpSortKeys(aggregate);
  if (!OrdersBySortKey(aggregate)) {
    return false;
  }
  const auto bindings_out = aggregate.GetColumnBindings();
  const auto filtered_group = aggregate.group_limit.FilterColumn();

  column_binding_map_t<bool> can_compress;
  const auto read_column = [&](const Expression& expression,
                               bool compressible) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      expression, [&](const BoundColumnRefExpression& column) {
        auto& entry =
          can_compress.try_emplace(column.Binding(), true).first->second;
        entry &= compressible && RefersToSameObject(expression, column);
      });
  };
  for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
    const bool filtered =
      filtered_group.IsValid() && filtered_group.GetIndex() == group_idx;
    read_column(*groups[group_idx], !filtered && !bucketed_groups.contains(
                                                   bindings_out[group_idx]));
  }
  for (auto& expression : aggregate.expressions) {
    auto& function = downCast<BoundAggregateExpression>(*expression);
    auto& children = function.GetChildren();
    read_column(*children[0], true);
    for (idx_t child = 1; child < children.size(); child++) {
      if (!IsSortKey(*children[child])) {
        read_column(*children[child], false);
        continue;
      }
      for (auto& key :
           downCast<BoundFunctionExpression>(*children[child]).GetChildren()) {
        read_column(*key, true);
      }
    }
  }

  aggregate.children[0]->ResolveOperatorTypes();
  const auto input_bindings = aggregate.children[0]->GetColumnBindings();
  const auto& input_types = aggregate.children[0]->types;
  column_binding_map_t<std::unique_ptr<CompressExpression>> compressed;
  std::vector<ColumnBinding> columns;
  std::vector<std::unique_ptr<Expression>> projections;
  for (idx_t i = 0; i < input_bindings.size(); i++) {
    const auto column = can_compress.find(input_bindings[i]);
    if (column == can_compress.end()) {
      continue;
    }
    std::unique_ptr<Expression> input =
      std::make_unique<BoundColumnRefExpression>(input_types[i],
                                                 input_bindings[i]);
    const auto stats = statistics_map.find(input_bindings[i]);
    auto compress =
      column->second && stats != statistics_map.end() && stats->second
        ? GetCompressExpression(input->Copy(), *stats->second)
        : nullptr;
    columns.push_back(input_bindings[i]);
    projections.push_back(compress ? std::move(compress->expression)
                                   : std::move(input));
    if (compress) {
      compressed.emplace(input_bindings[i], std::move(compress));
    }
  }
  if (compressed.empty()) {
    return true;
  }

  auto projection = std::make_unique<LogicalProjection>(
    optimizer.binder.GenerateTableIndex(), std::move(projections));
  projection->SetEstimatedCardinality(
    aggregate.children[0]->EstimateCardinality(context));
  projection->children.push_back(std::move(aggregate.children[0]));
  projection->ResolveOwnTypes();
  const auto new_bindings = projection->GetColumnBindings();
  ColumnBindingReplacer replacer;
  for (idx_t i = 0; i < columns.size(); i++) {
    replacer.replacement_bindings.emplace_back(columns[i], new_bindings[i],
                                               projection->types[i]);
    const auto stats = statistics_map.find(columns[i]);
    const auto compress = compressed.find(columns[i]);
    if (compress != compressed.end()) {
      statistics_map[new_bindings[i]] = compress->second->stats->ToUnique();
    } else if (stats != statistics_map.end() && stats->second) {
      statistics_map[new_bindings[i]] = stats->second->ToUnique();
    }
  }

  CompressedMaterializationInfo info(*op, {}, {});
  const auto restore = [&](const Expression& input, ColumnBinding output,
                           BaseStatistics& stats) {
    CMBindingInfo binding_info(output, input.GetReturnType());
    binding_info.materialization_type =
      compressed.at(downCast<BoundColumnRefExpression>(input).Binding())
        ->materialization_type;
    binding_info.stats = stats.ToUnique();
    info.binding_map.emplace(output, std::move(binding_info));
  };
  const auto is_compressed = [&](const Expression& input) {
    return input.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
           compressed.contains(
             downCast<BoundColumnRefExpression>(input).Binding());
  };
  for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
    auto& group = groups[group_idx];
    if (is_compressed(*group)) {
      const auto binding = downCast<BoundColumnRefExpression>(*group).Binding();
      restore(*group, bindings_out[group_idx],
              group_stats[group_idx] ? *group_stats[group_idx]
                                     : *statistics_map.at(binding));
      group_stats[group_idx] = compressed.at(binding)->stats->ToUnique();
      statistics_map[bindings_out[group_idx]] =
        group_stats[group_idx]->ToUnique();
    }
    replacer.VisitExpression(&group);
  }
  FunctionBinder binder(context);
  for (idx_t expr_idx = 0; expr_idx < aggregate.expressions.size();
       expr_idx++) {
    auto& expression = aggregate.expressions[expr_idx];
    auto children = std::move(
      downCast<BoundAggregateExpression>(*expression).GetChildrenMutable());
    if (is_compressed(*children[0])) {
      const auto output = bindings_out[groups.size() + expr_idx];
      const auto binding =
        downCast<BoundColumnRefExpression>(*children[0]).Binding();
      const auto result_stats = statistics_map.find(output);
      const bool can_be_null = result_stats == statistics_map.end() ||
                               !result_stats->second ||
                               result_stats->second->CanHaveNull();
      auto input_stats = statistics_map.at(binding)->ToUnique();
      auto output_stats = compressed.at(binding)->stats->ToUnique();
      if (can_be_null) {
        input_stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
        output_stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
      }
      restore(*children[0], output, *input_stats);
      statistics_map[output] = std::move(output_stats);
    }
    std::vector<LogicalType> types;
    for (auto& child : children) {
      replacer.VisitExpression(&child);
      if (IsSortKey(*child)) {
        child = binder.BindScalarFunction(
          "create_sort_key",
          std::move(
            downCast<BoundFunctionExpression>(*child).GetChildrenMutable()));
      }
      types.push_back(child->GetReturnType());
    }
    const auto function = GetBuiltinAggregateFunction(
      context,
      downCast<BoundAggregateExpression>(*expression).Function().GetName(),
      std::move(types));
    auto alias = expression->GetAlias();
    expression = binder.BindAggregateFunction(function, std::move(children));
    expression->SetAlias(std::move(alias));
  }
  aggregate.children[0] = std::move(projection);
  CreateDecompressProjection(op, info);
  return true;
}

void CompressedMaterialization::CompressAggregate(
  std::unique_ptr<LogicalOperator>& op) {
  if (CompressOrderedDistinct(op)) {
    return;
  }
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

  // Anything referenced in the aggregate functions is also excluded, except the
  // columns that first() only carries
  column_binding_map_t<idx_t> carried;
  for (idx_t expr_idx = 0; expr_idx < aggregate.expressions.size();
       expr_idx++) {
    const auto& expr = *aggregate.expressions[expr_idx];
    D_ASSERT(expr.GetExpressionType() == ExpressionType::BOUND_AGGREGATE);
    const auto& aggr_expr = downCast<BoundAggregateExpression>(expr);
    const auto column =
      aggregate.removes_duplicates ? CarriedColumn(aggr_expr) : nullptr;
    if (!column || colref_groups.contains(column->Binding()) ||
        !carried.emplace(column->Binding(), expr_idx).second) {
      for (const auto& child : aggr_expr.GetChildren()) {
        GetReferencedBindings(*child, referenced_bindings);
      }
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

  absl::erase_if(carried, [&](const auto& column) {
    return referenced_bindings.contains(column.first);
  });
  for (auto& column : carried) {
    referenced_bindings.insert(column.first);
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
  for (auto& [binding, expr_idx] : carried) {
    auto& expression = aggregate.expressions[expr_idx];
    auto& children =
      downCast<BoundAggregateExpression>(*expression).GetChildrenMutable();
    const auto stats = statistics_map.find(binding);
    auto compress_expr =
      stats == statistics_map.end() || !stats->second
        ? nullptr
        : GetCompressExpression(children[0]->Copy(), *stats->second);
    if (!compress_expr) {
      continue;
    }
    const auto output = bindings_out[groups.size() + expr_idx];
    const auto result_stats = statistics_map.find(output);
    const bool can_be_null = result_stats == statistics_map.end() ||
                             !result_stats->second ||
                             result_stats->second->CanHaveNull();
    CMBindingInfo binding_info(output, children[0]->GetReturnType());
    binding_info.materialization_type = compress_expr->materialization_type;
    binding_info.stats = stats->second->ToUnique();
    if (can_be_null) {
      binding_info.stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    }
    info.binding_map.emplace(output, std::move(binding_info));
    if (!CompressIntoChildProjection(*op, binding, *compress_expr)) {
      children[0] = std::move(compress_expr->expression);
    }
    auto alias = expression->GetAlias();
    auto& filter =
      downCast<BoundAggregateExpression>(*expression).GetFilterMutable();
    const auto function = GetBuiltinAggregateFunction(
      context, FirstFun::Name, {children[0]->GetReturnType()});
    expression = FunctionBinder(context).BindAggregateFunction(
      function, std::move(children), std::move(filter));
    expression->SetAlias(std::move(alias));
    if (can_be_null) {
      compress_expr->stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    }
    statistics_map[output] = std::move(compress_expr->stats);
  }
  if (!info.binding_map.empty()) {
    CreateDecompressProjection(op, info);
  }
}

}  // namespace duckdb
