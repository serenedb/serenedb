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

#pragma once

#include <functional>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "server/optimizer/relation_statistics/relation_statistics.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/operator.hpp"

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

//! The column an operator adds to the ones of its children
struct AddedColumn {
  TableIndex table_index;
  idx_t distinct_count = 0;
  std::string_view name;
};

class RelationStatisticsHelper {
 public:
  static constexpr double DEFAULT_SELECTIVITY = 0.2;

 public:
  //! `cardinality` rows of columns of the children and of the added column, or
  //! nothing if a column is neither
  static std::optional<RelationStats> OutputStats(
    Identifier table_name, idx_t cardinality,
    const std::vector<ColumnBinding>& bindings,
    std::span<const std::reference_wrapper<const RelationStats>> children,
    const AddedColumn& added = {});
  //! `cardinality` rows of columns nothing is known about
  static RelationStats SourceStats(Identifier table_name, idx_t cardinality,
                                   LogicalOperator& op,
                                   std::string_view column_name);

  static idx_t InspectTableFilter(idx_t cardinality, const TableFilter& filter,
                                  BaseStatistics& base_stats);
  static RelationStats ExtractGetStats(LogicalGet& get, ClientContext& context);
  static RelationStats ExtractDummyScanStats(LogicalDummyScan& dummy_scan,
                                             ClientContext& context);
  static RelationStats ExtractExpressionGetStats(
    LogicalExpressionGet& expression_get, ClientContext& context);
  static RelationStats ExtractColumnDataGetStats(
    LogicalColumnDataGet& column_data_get, ClientContext& context);
  static RelationStats ExtractExplainStats(LogicalOperator& op) {
    return SourceStats(Identifier(op.GetName()), 3, op, "explain");
  }
  static std::optional<RelationStats> ExtractOperatorStats(
    LogicalOperator& op, ClientContext& context,
    const std::vector<std::reference_wrapper<const RelationStats>>&
      child_stats);
  static std::optional<RelationStats> ExtractProjectionStats(
    LogicalProjection& projection, const RelationStats& child_stats);
  static std::optional<RelationStats> ExtractAggregationStats(
    LogicalAggregate& aggregate, const RelationStats& child_stats,
    bool counts_duplicates = false);
  static std::optional<RelationStats> ExtractWindowStats(
    LogicalWindow& window, const RelationStats& child_stats);
  static RelationStats ExtractEmptyResultStats(LogicalEmptyResult& empty);
  static std::optional<RelationStats> ProjectOutputStats(
    const RelationStats& stats, LogicalOperator& op);
  static std::optional<RelationStats> RebindOutputStats(
    const RelationStats& stats, LogicalOperator& op);
  static idx_t EstimateDistinctCardinality(
    const std::vector<DistinctCount>& distinct_counts, idx_t input_cardinality);
  static std::unique_ptr<BaseStatistics> GetColumnStatistics(
    LogicalGet& get, ClientContext& context, const ColumnIndex& column_id);

 private:
  static DistinctCount GetDistinctCount(LogicalGet& get, ClientContext& context,
                                        const ColumnIndex& column_id,
                                        idx_t base_table_cardinality);
};

}  // namespace duckdb
