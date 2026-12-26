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

#include "iresearch/optimizer/relation_statistics/relation_statistics_helper.hpp"

#include <math.h>

#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/unique_keys.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct ExpressionBinding {
  bool FoundExpression() const { return expression; }

  bool FoundColumnRef() const {
    return FoundExpression() &&
           expression->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
  }

  optional_ptr<Expression> expression;
  ColumnBinding child_binding;
  bool expression_is_constant = false;
};

static ExpressionBinding GetChildColumnBinding(Expression& expr) {
  ExpressionBinding result;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION: {
      auto& function = downCast<BoundFunctionExpression>(expr);
      if (function.GetChildren().empty()) {
        result.expression = expr;
        result.expression_is_constant = true;
        return result;
      }
      break;
    }
    case ExpressionClass::BOUND_COLUMN_REF: {
      result.expression = expr;
      result.child_binding = downCast<BoundColumnRefExpression>(expr).Binding();
      return result;
    }
    case ExpressionClass::BOUND_LAMBDA:
    case ExpressionClass::BOUND_LAMBDA_REF:
    case ExpressionClass::BOUND_CONSTANT:
    case ExpressionClass::BOUND_DEFAULT:
    case ExpressionClass::BOUND_PARAMETER:
    case ExpressionClass::BOUND_REF:
      result.expression = expr;
      result.expression_is_constant = true;
      return result;
    default:
      break;
  }
  ExpressionIterator::EnumerateChildren(
    expr, [&](std::unique_ptr<Expression>& child) {
      if (result.FoundColumnRef()) {
        return;
      }
      auto child_result = GetChildColumnBinding(*child);
      if (child_result.FoundExpression()) {
        result = child_result;
      }
    });
  return result;
}

static Identifier ColumnStatsName(const Expression& expression,
                                  const ColumnBinding& binding) {
  return expression.HasAlias() ? expression.GetAlias()
                               : Identifier(binding.ToString());
}

std::optional<RelationStats> RelationStatisticsHelper::ExtractProjectionStats(
  LogicalProjection& projection, const RelationStats& child_stats) {
  RelationStats result;
  result.cardinality = child_stats.cardinality;
  result.table_name = Identifier(projection.GetName());
  result.stats_initialized = true;
  auto bindings = projection.GetColumnBindings();
  D_ASSERT(bindings.size() == projection.expressions.size());
  RelationColumnLookup child_columns(child_stats);
  for (idx_t expression_idx = 0; expression_idx < projection.expressions.size();
       expression_idx++) {
    auto& expression = *projection.expressions[expression_idx];
    auto expression_binding = GetChildColumnBinding(expression);
    DistinctCount distinct_count(result.cardinality,
                                 DistinctCountSource::CARDINALITY);
    if (expression_binding.expression_is_constant) {
      distinct_count = DistinctCount(std::min<idx_t>(result.cardinality, 1),
                                     DistinctCountSource::EXACT);
    } else if (expression_binding.FoundColumnRef()) {
      auto child_column =
        child_columns.GetColumnStats(expression_binding.child_binding);
      if (!child_column) {
        return {};
      }
      distinct_count = child_column->distinct_count;
    }
    result.columns.emplace_back(
      bindings[expression_idx], distinct_count,
      ColumnStatsName(expression, bindings[expression_idx]));
  }
  result.Verify(bindings);
  return result;
}

idx_t RelationStatisticsHelper::EstimateDistinctCardinality(
  const std::vector<DistinctCount>& distinct_counts, idx_t input_cardinality) {
  if (distinct_counts.empty()) {
    return input_cardinality / 2;
  }
  double product = 1;
  for (auto& distinct_count : distinct_counts) {
    product *=
      static_cast<double>(std::max<idx_t>(distinct_count.distinct_count, 1));
  }
  product *= pow(0.95, static_cast<double>(distinct_counts.size() - 1));
  const auto multiplier =
    1.0 - exp(-static_cast<double>(input_cardinality) / product);
  const auto estimate = multiplier == 0 ? static_cast<double>(input_cardinality)
                                        : product * multiplier;
  auto result = LossyNumericCast<idx_t>(
    std::min(static_cast<double>(input_cardinality), estimate));
  return input_cardinality > 0 ? std::max<idx_t>(result, 1) : 0;
}

static std::optional<idx_t> EstimateFirstRows(const LogicalWindow& window,
                                              const Expression& condition,
                                              const RelationStats& stats) {
  const auto bound = GetUpperBound(condition);
  if (!bound || bound->column.table_index != window.window_index) {
    return std::nullopt;
  }
  auto& row_number = downCast<BoundWindowExpression>(
    *window.expressions[bound->column.column_index]);
  if (row_number.GetExpressionType() != ExpressionType::WINDOW_ROW_NUMBER) {
    return std::nullopt;
  }
  std::vector<DistinctCount> distinct_counts;
  for (auto& partition : row_number.Partitions()) {
    if (partition->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      return std::nullopt;
    }
    auto column = stats.GetColumnStats(
      downCast<BoundColumnRefExpression>(*partition).Binding());
    if (!column) {
      return std::nullopt;
    }
    distinct_counts.push_back(column->distinct_count);
  }
  const auto partitions =
    distinct_counts.empty()
      ? 1
      : RelationStatisticsHelper::EstimateDistinctCardinality(
          distinct_counts, stats.cardinality);
  idx_t rows;
  return TryMultiplyOperator::Operation(partitions, bound->value, rows)
           ? std::min(rows, stats.cardinality)
           : stats.cardinality;
}

idx_t RelationStatisticsHelper::EstimateFilterCardinality(
  const LogicalOperator& input, const RelationStats& input_stats,
  const std::vector<std::reference_wrapper<LogicalOperator>>& filters) {
  auto cardinality = input_stats.cardinality;
  bool has_other_conditions = false;
  for (auto& filter : filters) {
    for (auto& condition : filter.get().expressions) {
      const auto rows = input.type == LogicalOperatorType::LOGICAL_WINDOW
                          ? EstimateFirstRows(downCast<LogicalWindow>(input),
                                              *condition, input_stats)
                          : std::nullopt;
      if (rows) {
        cardinality = std::min(cardinality, *rows);
      } else {
        has_other_conditions = true;
      }
    }
  }
  if (cardinality == 0 || !has_other_conditions) {
    return cardinality;
  }
  return std::max<idx_t>(
    LossyNumericCast<idx_t>(static_cast<double>(cardinality) *
                            DEFAULT_SELECTIVITY),
    1);
}

std::optional<RelationStats> RelationStatisticsHelper::ExtractAggregationStats(
  LogicalAggregate& aggregate, const RelationStats& child_stats) {
  std::vector<DistinctCount> cardinality_counts;
  RelationColumnLookup child_columns(child_stats);
  auto grouping_sets = aggregate.grouping_sets;
  auto max_groups = child_stats.cardinality;
  if (grouping_sets.empty()) {
    max_groups = EstimateDistinctCardinality({}, child_stats.cardinality);
    auto& all_groups = grouping_sets.emplace_back();
    for (auto group_idx :
         ProjectionIndex::GetIndexes(aggregate.groups.size())) {
      all_groups.insert(group_idx);
    }
  }
  for (auto& grouping_set : grouping_sets) {
    std::vector<DistinctCount> set_counts;
    for (auto group_idx : grouping_set) {
      auto& group = aggregate.GetGroupExpression(group_idx);
      if (group.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
        continue;
      }
      auto column = child_columns.GetColumnStats(
        downCast<BoundColumnRefExpression>(group).Binding());
      if (!column) {
        return {};
      }
      auto count = column->distinct_count;
      count.distinct_count = std::max<idx_t>(count.distinct_count, 1);
      set_counts.push_back(count);
    }
    if (set_counts.size() > cardinality_counts.size()) {
      cardinality_counts = std::move(set_counts);
    }
  }

  RelationStats result;
  result.cardinality =
    aggregate.groups.empty()
      ? 1
      : std::min(max_groups, EstimateDistinctCardinality(
                               cardinality_counts, child_stats.cardinality));
  result.table_name = Identifier(aggregate.GetName());
  result.stats_initialized = true;
  auto bindings = aggregate.GetColumnBindings();
  for (idx_t group_idx = 0; group_idx < aggregate.groups.size(); group_idx++) {
    auto& group = *aggregate.groups[group_idx];
    DistinctCount distinct_count(result.cardinality,
                                 DistinctCountSource::CARDINALITY);
    if (group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
      auto child_column = child_columns.GetColumnStats(
        downCast<BoundColumnRefExpression>(group).Binding());
      if (!child_column) {
        return {};
      }
      distinct_count = child_column->distinct_count;
      if (distinct_count.source != DistinctCountSource::CARDINALITY) {
        distinct_count.distinct_count =
          std::min(distinct_count.distinct_count, result.cardinality);
      }
    }
    auto& binding = bindings[result.columns.size()];
    result.columns.emplace_back(binding, distinct_count,
                                ColumnStatsName(group, binding));
  }
  for (auto& expression : aggregate.expressions) {
    auto& binding = bindings[result.columns.size()];
    result.columns.emplace_back(
      binding,
      DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
      ColumnStatsName(*expression, binding));
  }
  for (idx_t grouping_idx = 0;
       grouping_idx < aggregate.grouping_functions.size(); grouping_idx++) {
    auto grouping_count = std::min<idx_t>(
      result.cardinality, std::max<idx_t>(aggregate.grouping_sets.size(), 1));
    result.columns.emplace_back(
      bindings[result.columns.size()],
      DistinctCount(grouping_count, DistinctCountSource::CARDINALITY),
      Identifier("grouping"));
  }
  result.Verify(bindings);
  return result;
}

std::optional<RelationStats> RelationStatisticsHelper::ExtractWindowStats(
  LogicalWindow& window, const RelationStats& child_stats) {
  RelationStats result;
  result.cardinality = child_stats.cardinality;
  result.table_name = Identifier(window.GetName());
  result.stats_initialized = true;
  RelationColumnLookup child_columns(child_stats);
  for (auto& binding : window.GetColumnBindings()) {
    auto child_column = child_columns.GetColumnStats(binding);
    if (child_column) {
      result.columns.emplace_back(binding, child_column->distinct_count,
                                  child_column->name);
    } else if (binding.table_index == window.window_index) {
      result.columns.emplace_back(
        binding,
        DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
        Identifier("window"));
    } else {
      return {};
    }
  }
  result.Verify(window.GetColumnBindings());
  return result;
}

RelationStats RelationStatisticsHelper::ExtractEmptyResultStats(
  LogicalEmptyResult& empty) {
  RelationStats result;
  result.cardinality = 0;
  result.table_name = Identifier(empty.GetName());
  result.stats_initialized = true;
  for (auto& binding : empty.GetColumnBindings()) {
    result.columns.emplace_back(
      binding, DistinctCount(0, DistinctCountSource::CARDINALITY),
      Identifier("empty_result_column"));
  }
  result.Verify(empty.GetColumnBindings());
  return result;
}

std::optional<RelationStats> RelationStatisticsHelper::ProjectOutputStats(
  const RelationStats& stats, LogicalOperator& op) {
  if (!stats.stats_initialized) {
    return {};
  }
  RelationStats result;
  result.cardinality = stats.cardinality;
  result.filter_strength = stats.filter_strength;
  result.stats_initialized = true;
  result.table_name = stats.table_name;
  RelationColumnLookup columns(stats);
  for (auto& binding : op.GetColumnBindings()) {
    auto column = columns.GetColumnStats(binding);
    if (!column) {
      return {};
    }
    result.columns.push_back(*column);
  }
  result.Verify(op.GetColumnBindings());
  return result;
}

std::optional<RelationStats> RelationStatisticsHelper::RebindOutputStats(
  const RelationStats& stats, LogicalOperator& op) {
  auto bindings = op.GetColumnBindings();
  if (!stats.stats_initialized || bindings.size() != stats.columns.size()) {
    return {};
  }
  auto result = stats;
  for (idx_t column_idx = 0; column_idx < bindings.size(); column_idx++) {
    result.columns[column_idx].binding = bindings[column_idx];
  }
  result.Verify(bindings);
  return result;
}

}  // namespace duckdb
