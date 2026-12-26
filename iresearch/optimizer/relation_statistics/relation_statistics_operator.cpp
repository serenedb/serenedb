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

#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static std::optional<RelationStats> ProjectChildStats(
  LogicalOperator& op,
  const std::vector<std::reference_wrapper<const RelationStats>>& children,
  idx_t cardinality) {
  RelationStats result;
  result.cardinality = cardinality;
  result.stats_initialized = true;
  result.table_name = Identifier(op.GetName());
  std::vector<RelationColumnLookup> lookups;
  lookups.reserve(children.size());
  for (auto& child : children) {
    lookups.emplace_back(child.get());
  }
  for (auto& binding : op.GetColumnBindings()) {
    optional_ptr<const RelationColumnStats> source;
    for (auto& lookup : lookups) {
      source = lookup.GetColumnStats(binding);
      if (source) {
        break;
      }
    }
    if (!source) {
      return {};
    }
    result.columns.emplace_back(binding, source->distinct_count, source->name);
  }
  result.Verify(op.GetColumnBindings());
  return result;
}

static idx_t JoinCardinality(LogicalComparisonJoin& join,
                             const RelationStats& left,
                             const RelationStats& right) {
  switch (join.join_type) {
    case JoinType::RIGHT_ANTI:
    case JoinType::RIGHT_SEMI:
      return right.cardinality;
    case JoinType::ANTI:
    case JoinType::SEMI:
    case JoinType::SINGLE:
    case JoinType::MARK:
      return left.cardinality;
    default:
      return std::max(left.cardinality, right.cardinality);
  }
}

static std::optional<RelationStats> ExtractGetWithChildStats(
  LogicalGet& get, ClientContext& context, const RelationStats& child_stats) {
  auto result = RelationStatisticsHelper::ExtractGetStats(get, context);
  result.cardinality = child_stats.cardinality;
  RelationColumnLookup child_columns(child_stats);
  for (auto& binding : get.GetColumnBindings()) {
    if (binding.table_index == get.table_index) {
      continue;
    }
    auto child_column = child_columns.GetColumnStats(binding);
    if (!child_column) {
      return {};
    }
    result.columns.emplace_back(binding, child_column->distinct_count,
                                child_column->name);
  }
  result.Verify(get.GetColumnBindings());
  return result;
}

static std::optional<RelationStats> ExtractUnnestStats(
  LogicalOperator& op, const RelationStats& child_stats) {
  auto& unnest = downCast<LogicalUnnest>(op);
  RelationStats result;
  result.cardinality = child_stats.cardinality;
  result.stats_initialized = true;
  result.table_name = Identifier(op.GetName());
  RelationColumnLookup child_columns(child_stats);
  for (auto& binding : op.GetColumnBindings()) {
    auto child_column = child_columns.GetColumnStats(binding);
    if (child_column) {
      result.columns.emplace_back(binding, child_column->distinct_count,
                                  child_column->name);
    } else if (binding.table_index == unnest.unnest_index) {
      result.columns.emplace_back(
        binding,
        DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
        Identifier("unnest"));
    } else {
      return {};
    }
  }
  result.Verify(op.GetColumnBindings());
  return result;
}

static std::optional<RelationStats> ExtractComparisonJoinStats(
  LogicalComparisonJoin& join,
  const std::vector<std::reference_wrapper<const RelationStats>>& child_stats) {
  if (child_stats.size() != 2) {
    return {};
  }
  auto cardinality = JoinCardinality(join, child_stats[0], child_stats[1]);
  auto result = ProjectChildStats(join, child_stats, cardinality);
  if (result || join.join_type != JoinType::MARK) {
    return result;
  }

  RelationStats mark_result;
  mark_result.cardinality = cardinality;
  mark_result.stats_initialized = true;
  mark_result.table_name = Identifier(join.GetName());
  RelationColumnLookup left_columns(child_stats[0].get());
  for (auto& binding : join.GetColumnBindings()) {
    auto column = left_columns.GetColumnStats(binding);
    if (column) {
      mark_result.columns.emplace_back(binding, column->distinct_count,
                                       column->name);
    } else if (binding.table_index == join.mark_index) {
      mark_result.columns.emplace_back(
        binding,
        DistinctCount(std::min<idx_t>(cardinality, 3),
                      DistinctCountSource::CARDINALITY),
        Identifier("mark"));
    } else {
      return {};
    }
  }
  mark_result.Verify(join.GetColumnBindings());
  return mark_result;
}

static std::optional<RelationStats> ExtractCrossProductStats(
  LogicalOperator& op,
  const std::vector<std::reference_wrapper<const RelationStats>>& child_stats) {
  if (child_stats.size() != 2) {
    return {};
  }
  idx_t cardinality;
  if (!TryMultiplyOperator::Operation(child_stats[0].get().cardinality,
                                      child_stats[1].get().cardinality,
                                      cardinality)) {
    cardinality = std::numeric_limits<idx_t>::max();
  }
  return ProjectChildStats(op, child_stats, cardinality);
}

RelationStats RelationStatisticsHelper::ExtractExplainStats(
  LogicalOperator& op) {
  RelationStats result;
  result.cardinality = 3;
  result.stats_initialized = true;
  result.table_name = Identifier(op.GetName());
  for (auto& binding : op.GetColumnBindings()) {
    result.columns.emplace_back(
      binding,
      DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
      Identifier("explain"));
  }
  result.Verify(op.GetColumnBindings());
  return result;
}

std::optional<RelationStats> RelationStatisticsHelper::ExtractOperatorStats(
  LogicalOperator& op, ClientContext& context,
  const std::vector<std::reference_wrapper<const RelationStats>>& child_stats) {
  if (child_stats.size() != op.children.size()) {
    return {};
  }
  for (idx_t child_idx = 0; child_idx < child_stats.size(); child_idx++) {
    auto& stats = child_stats[child_idx].get();
    if (!stats.stats_initialized ||
        !stats.MatchesBindings(op.children[child_idx]->GetColumnBindings())) {
      return {};
    }
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET:
      if (child_stats.empty()) {
        return ExtractGetStats(downCast<LogicalGet>(op), context);
      }
      return child_stats.size() == 1
               ? ExtractGetWithChildStats(downCast<LogicalGet>(op), context,
                                          child_stats[0].get())
               : std::optional<RelationStats>();
    case LogicalOperatorType::LOGICAL_DELIM_GET:
      return ExtractDelimGetStats(downCast<LogicalDelimGet>(op), context);
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
      return ExtractDummyScanStats(downCast<LogicalDummyScan>(op), context);
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
      return ExtractExpressionGetStats(downCast<LogicalExpressionGet>(op),
                                       context);
    case LogicalOperatorType::LOGICAL_CHUNK_GET:
      return ExtractColumnDataGetStats(downCast<LogicalColumnDataGet>(op),
                                       context);
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return ExtractProjectionStats(downCast<LogicalProjection>(op),
                                    child_stats[0].get());
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return ExtractAggregationStats(downCast<LogicalAggregate>(op),
                                     child_stats[0].get());
    case LogicalOperatorType::LOGICAL_WINDOW:
      return ExtractWindowStats(downCast<LogicalWindow>(op),
                                child_stats[0].get());
    case LogicalOperatorType::LOGICAL_DISTINCT:
      return ExtractDistinctStats(downCast<LogicalDistinct>(op),
                                  child_stats[0].get());
    case LogicalOperatorType::LOGICAL_FILTER: {
      if (child_stats.size() != 1) {
        return {};
      }
      auto cardinality = child_stats[0].get().cardinality;
      if (cardinality > 0) {
        cardinality = std::max<idx_t>(
          LossyNumericCast<idx_t>(double(cardinality) * DEFAULT_SELECTIVITY),
          1);
      }
      return ProjectChildStats(op, child_stats, cardinality);
    }
    case LogicalOperatorType::LOGICAL_UNNEST:
      return ExtractUnnestStats(op, child_stats[0].get());
    case LogicalOperatorType::LOGICAL_LIMIT: {
      if (child_stats.size() != 1) {
        return {};
      }
      auto cardinality = child_stats[0].get().cardinality;
      auto& limit = downCast<LogicalLimit>(op);
      if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
        cardinality = std::min(cardinality, limit.limit_val.GetConstantValue());
      }
      return ProjectChildStats(op, child_stats, cardinality);
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      return ExtractComparisonJoinStats(downCast<LogicalComparisonJoin>(op),
                                        child_stats);
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      return ExtractCrossProductStats(op, child_stats);
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
      return ExtractEmptyResultStats(downCast<LogicalEmptyResult>(op));
    case LogicalOperatorType::LOGICAL_EXPLAIN:
      return ExtractExplainStats(op);
    default:
      return {};
  }
}

}  // namespace duckdb
