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

#include "iresearch/optimizer/relation_statistics/relation_statistics.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class ClientContext;
class LogicalAggregate;
class LogicalColumnDataGet;
class LogicalDummyScan;
class LogicalEmptyResult;
class LogicalExpressionGet;
class LogicalGet;
class LogicalProjection;
class LogicalWindow;

struct ValueRange {
  double min;
  double max;
};

struct RangeEstimate {
  idx_t rows;
  bool covers_all_filters;
};

class RelationStatisticsHelper {
 public:
  static constexpr double DEFAULT_SELECTIVITY = 0.2;

 public:
  static idx_t InspectTableFilter(idx_t cardinality, const TableFilter& filter,
                                  BaseStatistics& base_stats);
  static RangeEstimate EstimateRowsInRange(LogicalGet& get,
                                           ClientContext& context);
  static idx_t EstimateRowsKept(LogicalOperator& op, ClientContext& context);
  static std::optional<ValueRange> FindValueRange(LogicalOperator& op,
                                                  const ColumnBinding& column,
                                                  ClientContext& context);
  static RelationStats ExtractGetStats(LogicalGet& get, ClientContext& context);
  static RelationStats ExtractDummyScanStats(LogicalDummyScan& dummy_scan,
                                             ClientContext& context);
  static RelationStats ExtractExpressionGetStats(
    LogicalExpressionGet& expression_get, ClientContext& context);
  static RelationStats ExtractColumnDataGetStats(
    LogicalColumnDataGet& column_data_get, ClientContext& context);
  static RelationStats ExtractExplainStats(LogicalOperator& op);
  static std::optional<RelationStats> ExtractOperatorStats(
    LogicalOperator& op, ClientContext& context,
    const std::vector<std::reference_wrapper<const RelationStats>>&
      child_stats);
  static std::optional<RelationStats> ExtractProjectionStats(
    LogicalProjection& projection, const RelationStats& child_stats);
  static std::optional<RelationStats> ExtractAggregationStats(
    LogicalAggregate& aggregate, const RelationStats& child_stats);
  static std::optional<RelationStats> ExtractWindowStats(
    LogicalWindow& window, const RelationStats& child_stats);
  static RelationStats ExtractEmptyResultStats(LogicalEmptyResult& empty);
  static std::optional<RelationStats> ProjectOutputStats(
    const RelationStats& stats, LogicalOperator& op);
  static std::optional<RelationStats> RebindOutputStats(
    const RelationStats& stats, LogicalOperator& op);
  static idx_t EstimateDistinctCardinality(
    const std::vector<DistinctCount>& distinct_counts, idx_t input_cardinality);
  static idx_t EstimateFilterCardinality(
    const LogicalOperator& input, const RelationStats& input_stats,
    const std::vector<std::reference_wrapper<LogicalOperator>>& filters);
  static std::unique_ptr<BaseStatistics> GetColumnStatistics(
    LogicalGet& get, ClientContext& context, const ColumnIndex& column_id);

 private:
  static DistinctCount GetDistinctCount(LogicalGet& get, ClientContext& context,
                                        const ColumnIndex& column_id,
                                        idx_t base_table_cardinality);
};

}  // namespace duckdb
