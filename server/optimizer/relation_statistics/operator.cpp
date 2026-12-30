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

#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/relation_statistics/helper.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/dummy_scan.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/unnest.hpp"
#include "server/planner/operator/window.hpp"

namespace duckdb {

static std::optional<RelationStats> ProjectChildStats(
  LogicalOperator& op,
  const std::vector<std::reference_wrapper<const RelationStats>>& children,
  idx_t cardinality) {
  return RelationStatisticsHelper::OutputStats(
    Identifier(op.GetName()), cardinality, op.GetColumnBindings(), children);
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
  result.cardinality = get.EstimateInOutCardinality(child_stats.cardinality);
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
  LogicalUnnest& unnest, const RelationStats& child_stats) {
  return RelationStatisticsHelper::OutputStats(
    Identifier(unnest.GetName()), child_stats.cardinality,
    unnest.GetColumnBindings(), {{child_stats}},
    {unnest.unnest_index, child_stats.cardinality, "unnest"});
}

static std::optional<RelationStats> ExtractComparisonJoinStats(
  LogicalComparisonJoin& join,
  const std::vector<std::reference_wrapper<const RelationStats>>& child_stats) {
  if (child_stats.size() != 2) {
    return {};
  }
  const auto cardinality =
    JoinCardinality(join, child_stats[0], child_stats[1]);
  return RelationStatisticsHelper::OutputStats(
    Identifier(join.GetName()), cardinality, join.GetColumnBindings(),
    child_stats, {join.mark_index, std::min<idx_t>(cardinality, 3), "mark"});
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
  return SourceStats(Identifier(op.GetName()), 3, op, "explain");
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
      return ExtractUnnestStats(downCast<LogicalUnnest>(op),
                                child_stats[0].get());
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
