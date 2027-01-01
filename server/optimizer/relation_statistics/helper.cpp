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

#include "server/optimizer/relation_statistics/helper.hpp"

#include <math.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/window.hpp"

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

std::optional<RelationStats> RelationStatisticsHelper::OutputStats(
  Identifier table_name, idx_t cardinality,
  const std::vector<ColumnBinding>& bindings,
  std::span<const std::reference_wrapper<const RelationStats>> children,
  const AddedColumn& added) {
  RelationStats result;
  result.cardinality = cardinality;
  result.table_name = std::move(table_name);
  result.stats_initialized = true;
  std::vector<RelationColumnLookup> lookups;
  lookups.reserve(children.size());
  for (const RelationStats& child : children) {
    lookups.emplace_back(child);
  }
  result.columns.reserve(bindings.size());
  for (const auto& binding : bindings) {
    optional_ptr<const RelationColumnStats> source;
    for (const auto& lookup : lookups) {
      source = lookup.GetColumnStats(binding);
      if (source) {
        break;
      }
    }
    if (source) {
      result.columns.emplace_back(binding, source->distinct_count,
                                  source->name);
    } else if (binding.table_index == added.table_index) {
      result.columns.emplace_back(
        binding,
        DistinctCount(added.distinct_count, DistinctCountSource::CARDINALITY),
        Identifier(added.name));
    } else {
      return {};
    }
  }
  result.Verify(bindings);
  return result;
}

RelationStats RelationStatisticsHelper::SourceStats(
  Identifier table_name, idx_t cardinality, LogicalOperator& op,
  std::string_view column_name) {
  RelationStats result;
  result.cardinality = cardinality;
  result.table_name = std::move(table_name);
  result.stats_initialized = true;
  const auto bindings = op.GetColumnBindings();
  result.columns.reserve(bindings.size());
  for (const auto& binding : bindings) {
    result.columns.emplace_back(
      binding, DistinctCount(cardinality, DistinctCountSource::CARDINALITY),
      Identifier(column_name));
  }
  result.Verify(bindings);
  return result;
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
  LogicalAggregate& aggregate, const RelationStats& child_stats,
  bool counts_duplicates) {
  std::vector<DistinctCount> cardinality_counts;
  RelationColumnLookup child_columns(child_stats);
  auto grouping_sets = aggregate.grouping_sets;
  if (aggregate.removes_duplicates && grouping_sets.empty()) {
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
  if (aggregate.removes_duplicates && counts_duplicates) {
    result.cardinality = child_stats.cardinality;
  } else {
    result.cardinality = aggregate.groups.empty()
                           ? 1
                           : EstimateDistinctCardinality(
                               cardinality_counts, child_stats.cardinality);
  }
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
      if (aggregate.removes_duplicates) {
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
    DistinctCount distinct_count(result.cardinality,
                                 DistinctCountSource::CARDINALITY);
    if (aggregate.removes_duplicates) {
      auto& carried =
        *downCast<BoundAggregateExpression>(*expression).GetChildren()[0];
      const auto child_column =
        carried.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF
          ? child_columns.GetColumnStats(
              downCast<BoundColumnRefExpression>(carried).Binding())
          : nullptr;
      if (child_column) {
        distinct_count = child_column->distinct_count;
        distinct_count.distinct_count =
          std::min(distinct_count.distinct_count, result.cardinality);
      }
    }
    result.columns.emplace_back(binding, distinct_count,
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
  return OutputStats(Identifier(window.GetName()), child_stats.cardinality,
                     window.GetColumnBindings(), {{child_stats}},
                     {window.window_index, child_stats.cardinality, "window"});
}

RelationStats RelationStatisticsHelper::ExtractEmptyResultStats(
  LogicalEmptyResult& empty) {
  return SourceStats(Identifier(empty.GetName()), 0, empty,
                     "empty_result_column");
}

std::optional<RelationStats> RelationStatisticsHelper::ProjectOutputStats(
  const RelationStats& stats, LogicalOperator& op) {
  if (!stats.stats_initialized) {
    return {};
  }
  auto result = OutputStats(stats.table_name, stats.cardinality,
                            op.GetColumnBindings(), {{stats}});
  if (result) {
    result->filter_strength = stats.filter_strength;
  }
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
