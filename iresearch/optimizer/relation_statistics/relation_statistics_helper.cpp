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

#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/list.hpp"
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

std::optional<RelationStats> RelationStatisticsHelper::ExtractAggregationStats(
  LogicalAggregate& aggregate, const RelationStats& child_stats) {
  std::vector<DistinctCount> cardinality_counts;
  RelationColumnLookup child_columns(child_stats);
  for (auto& grouping_set : aggregate.grouping_sets) {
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
  result.cardinality = aggregate.groups.empty()
                         ? 1
                         : EstimateDistinctCardinality(cardinality_counts,
                                                       child_stats.cardinality);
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

static std::optional<DistinctCount> GetDistinctTargetCount(
  Expression& target, const RelationStats& child_stats) {
  switch (target.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF: {
      auto column = child_stats.GetColumnStats(
        downCast<BoundColumnRefExpression>(target).Binding());
      return column ? std::optional<DistinctCount>(column->distinct_count)
                    : std::optional<DistinctCount>();
    }
    case ExpressionClass::BOUND_REF: {
      auto index = downCast<BoundReferenceExpression>(target).Index();
      return index < child_stats.columns.size()
               ? std::optional<DistinctCount>(
                   child_stats.columns[index].distinct_count)
               : std::optional<DistinctCount>();
    }
    case ExpressionClass::BOUND_CONSTANT:
      return DistinctCount(std::min<idx_t>(child_stats.cardinality, 1),
                           DistinctCountSource::EXACT);
    default:
      return {};
  }
}

std::optional<RelationStats> RelationStatisticsHelper::ExtractDistinctStats(
  LogicalDistinct& distinct, const RelationStats& child_stats) {
  auto result = ProjectOutputStats(child_stats, distinct);
  if (!result) {
    return {};
  }
  std::vector<DistinctCount> distinct_counts;
  if (distinct.distinct_targets.empty()) {
    for (auto& column : child_stats.columns) {
      distinct_counts.push_back(column.distinct_count);
    }
  } else {
    for (auto& target : distinct.distinct_targets) {
      auto count = GetDistinctTargetCount(*target, child_stats);
      if (!count) {
        return result;
      }
      distinct_counts.push_back(*count);
    }
  }
  result->cardinality =
    EstimateDistinctCardinality(distinct_counts, child_stats.cardinality);
  for (auto& column : result->columns) {
    column.distinct_count.distinct_count =
      std::min(column.distinct_count.distinct_count, result->cardinality);
  }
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
