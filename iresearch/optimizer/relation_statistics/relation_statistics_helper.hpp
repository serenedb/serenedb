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

#pragma once

#include <optional>
#include <span>

#include "iresearch/optimizer/relation_statistics/relation_statistics.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class ClientContext;
class LogicalAggregate;
class LogicalColumnDataGet;
class LogicalDelimGet;
class LogicalDistinct;
class LogicalDummyScan;
class LogicalEmptyResult;
class LogicalExpressionGet;
class LogicalGet;
class LogicalProjection;
class LogicalWindow;

class RelationStatisticsHelper {
 public:
  static constexpr double DEFAULT_SELECTIVITY = 0.2;

 public:
  static idx_t InspectTableFilter(idx_t cardinality, const TableFilter& filter,
                                  BaseStatistics& base_stats);
  static RelationStats ExtractGetStats(LogicalGet& get, ClientContext& context);
  static RelationStats ExtractDelimGetStats(LogicalDelimGet& delim_get,
                                            ClientContext& context);
  static RelationStats ExtractDummyScanStats(LogicalDummyScan& dummy_scan,
                                             ClientContext& context);
  static RelationStats ExtractExpressionGetStats(
    LogicalExpressionGet& expression_get, ClientContext& context);
  static RelationStats ExtractColumnDataGetStats(
    LogicalColumnDataGet& column_data_get, ClientContext& context);
  static RelationStats ExtractExplainStats(LogicalOperator& op);
  static std::optional<RelationStats> ExtractOperatorStats(
    LogicalOperator& op, ClientContext& context,
    std::span<const std::reference_wrapper<const RelationStats>> child_stats);
  static std::optional<RelationStats> ExtractProjectionStats(
    LogicalProjection& projection, const RelationStats& child_stats);
  static std::optional<RelationStats> ExtractAggregationStats(
    LogicalAggregate& aggregate, const RelationStats& child_stats);
  static std::optional<RelationStats> ExtractWindowStats(
    LogicalWindow& window, const RelationStats& child_stats);
  static std::optional<RelationStats> ExtractDistinctStats(
    LogicalDistinct& distinct, const RelationStats& child_stats);
  static RelationStats ExtractEmptyResultStats(LogicalEmptyResult& empty);
  static std::optional<RelationStats> ProjectOutputStats(
    const RelationStats& stats, LogicalOperator& op);
  static std::optional<RelationStats> RebindOutputStats(
    const RelationStats& stats, LogicalOperator& op);
  static idx_t EstimateDistinctCardinality(
    std::span<const DistinctCount> distinct_counts, idx_t input_cardinality);
  static std::unique_ptr<BaseStatistics> GetColumnStatistics(
    LogicalGet& get, ClientContext& context, const ColumnIndex& column_id);

 private:
  static DistinctCount GetDistinctCount(LogicalGet& get, ClientContext& context,
                                        const ColumnIndex& column_id,
                                        idx_t base_table_cardinality);
};

}  // namespace duckdb
