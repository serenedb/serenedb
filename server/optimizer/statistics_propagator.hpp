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

#include <span>
#include <vector>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/parser/tree_delete.hpp"
#include "server/planner/bound_tokens.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/node_statistics.hpp"
#include "server/planner/operator/join_type.hpp"
#include "server/planner/operator/tokens.hpp"

namespace duckdb {

class Optimizer;
class ClientContext;
class LogicalOperator;
class TableFilter;

enum class StatisticsPropagationMode : uint8_t {
  FILTER_SIMPLIFICATION,
  FULL,
};

class StatisticsPropagator {
 public:
  StatisticsPropagator(
    Optimizer& optimizer, std::unique_ptr<LogicalOperator>& root,
    StatisticsPropagationMode mode = StatisticsPropagationMode::FULL);

  std::unique_ptr<NodeStatistics> PropagateStatistics(
    std::unique_ptr<LogicalOperator>& node_ptr);

  column_binding_map_t<std::unique_ptr<BaseStatistics>> GetStatisticsMap() {
    return std::move(statistics_map);
  }
  bool FilterBindingsChanged() const { return filter_bindings_changed; }
  bool HasRemovedExpressions() const { return removed_expressions; }
  bool HasEmptiedOperators() const { return emptied_operators; }

  //! Evaluate a function when every argument is known to be constant from its
  //! statistics.
  static std::unique_ptr<BaseStatistics> PropagateConstantInputs(
    ClientContext& context, const BoundFunctionExpression& func,
    std::span<const BaseStatistics> child_stats);
  //! Derive output statistics of a monotone function by evaluating it at the
  //! corners of its argument ranges (see ArgProperties). Returns nullptr when
  //! the bounds cannot be derived.
  static std::unique_ptr<BaseStatistics> PropagateMonotoneBounds(
    ClientContext& context, const BoundFunctionExpression& func,
    std::span<const BaseStatistics> child_stats);
  //! Compare two sets of statistics and return whether the comparison is always
  //! true or false
  static FilterPropagateResult PropagateComparison(const BaseStatistics& left,
                                                   const BaseStatistics& right,
                                                   ExpressionType comparison);
  static double MatchingShareOfRange(const BaseStatistics& column,
                                     const BaseStatistics& other,
                                     ExpressionType comparison);

 private:
  //! Propagate statistics through an operator
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalOperator& node, std::unique_ptr<LogicalOperator>& node_ptr);

  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalCopyToFile& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalCTERef& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalMaterializedCTE& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalFilter& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalGet& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalJoin& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalPositionalJoin& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalProjection& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalSecureView& op, std::unique_ptr<LogicalOperator>& node_ptr);
  void PropagateStatistics(LogicalComparisonJoin& op,
                           std::unique_ptr<LogicalOperator>& node_ptr);
  void PropagateStatistics(LogicalAnyJoin& op,
                           std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalSetOperation& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalAggregate& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalCrossProduct& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalLimit& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalOrder& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalTopN& op, std::unique_ptr<LogicalOperator>& node_ptr);
  std::unique_ptr<NodeStatistics> PropagateStatistics(
    LogicalWindow& op, std::unique_ptr<LogicalOperator>& node_ptr);

  std::unique_ptr<NodeStatistics> PropagateChildren(
    LogicalOperator& node, std::unique_ptr<LogicalOperator>& node_ptr);

  //! Return statistics from a constant value
  std::unique_ptr<BaseStatistics> StatisticsFromValue(const Value& input) {
    return BaseStatistics::FromConstant(input).ToUnique();
  }
  //! Update filter statistics from a filter with a constant
  void UpdateFilterStatistics(BaseStatistics& input,
                              ExpressionType comparison_type,
                              const Value& constant);
  //! Update statistics from a filter between two stats
  static void UpdateFilterStatistics(BaseStatistics& lstats,
                                     BaseStatistics& rstats,
                                     ExpressionType comparison_type);
  //! Update filter statistics from a generic comparison
  void UpdateFilterStatistics(const Expression& left, const Expression& right,
                              ExpressionType comparison_type);
  //! Update filter statistics from an expression
  void UpdateFilterStatistics(const Expression& condition);
  //! Set the statistics of a specific column binding to not contain null values
  void SetStatisticsNotNull(ColumnBinding binding);
  //! Determine whether a propagated condition can be pruned
  FilterPropagateResult ClassifyFilter(Expression& condition);
  //! Simplify conjunctions using filter truth semantics
  bool SimplifyFilter(std::unique_ptr<Expression>& condition);
  FilterPropagateResult PropagateCondition(
    std::unique_ptr<Expression>& condition);
  //! Propagate a filter condition
  FilterPropagateResult HandleFilter(std::unique_ptr<Expression>& condition);
  //! Rewrite a join whose condition can never match; returns true if the
  //! operator was replaced
  bool HandleJoinNeverMatches(LogicalJoin& join,
                              std::unique_ptr<LogicalOperator>& node_ptr);
  //! Rewrite a join whose condition always matches; returns true if the
  //! operator was replaced
  bool HandleJoinAlwaysMatches(LogicalJoin& join,
                               std::unique_ptr<LogicalOperator>& node_ptr);

  //! Run a comparison between the statistics and the table filter; returns the
  //! prune result
  FilterPropagateResult PropagateTableFilter(ColumnBinding stats_binding,
                                             BaseStatistics& stats,
                                             TableFilter& filter);
  //! Update filter statistics from a TableFilter
  void UpdateFilterStatistics(BaseStatistics& input, const TableFilter& filter);
  //! Update filter statistics from an ExpressionFilter expression
  void UpdateExpressionFilterStatistics(BaseStatistics& input,
                                        const Expression& expr);

  //! Add cardinalities together (i.e. new max is stats.max + new_stats.max):
  //! used for union
  static void AddCardinalities(std::unique_ptr<NodeStatistics>& stats,
                               const NodeStatistics& other);
  //! Multiply the cardinalities together (i.e. new max cardinality is stats.max
  //! * new_stats.max): used for joins/cross products
  static void MultiplyCardinalities(std::unique_ptr<NodeStatistics>& stats,
                                    const NodeStatistics& other);
  std::unique_ptr<NodeStatistics> JoinCardinalities(
    JoinType join_type, std::unique_ptr<NodeStatistics> left,
    std::unique_ptr<NodeStatistics> right);
  //! Creates and pushes down a filter based on join statistics
  void CreateFilterFromJoinStats(std::unique_ptr<LogicalOperator>& child,
                                 std::unique_ptr<Expression>& expr,
                                 const BaseStatistics& stats_before,
                                 const BaseStatistics& stats_after,
                                 double max_kept_share);

  std::vector<BaseStatistics> PropagateArguments(
    std::span<std::unique_ptr<Expression>> arguments);
  std::unique_ptr<BaseStatistics> PropagateExpression(
    std::unique_ptr<Expression>& expr);
  std::unique_ptr<BaseStatistics> PropagateExpression(
    Expression& expr, std::unique_ptr<Expression>& expr_ptr);
  //! Run a comparison between the statistics and the table filter; returns the
  //! prune result
  std::unique_ptr<BaseStatistics> PropagateExpression(
    BoundAggregateExpression& expr, std::unique_ptr<Expression>& expr_ptr);
  std::unique_ptr<BaseStatistics> PropagateBetween(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>& expr_ptr);
  std::unique_ptr<BaseStatistics> PropagateExpression(
    BoundCaseExpression& expr, std::unique_ptr<Expression>& expr_ptr);
  std::unique_ptr<BaseStatistics> PropagateExpression(
    BoundConjunctionExpression& expr, std::unique_ptr<Expression>& expr_ptr);
  std::unique_ptr<BaseStatistics> PropagateExpression(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>& expr_ptr);
  std::unique_ptr<BaseStatistics> PropagateExpression(
    BoundConstantExpression& expr, std::unique_ptr<Expression>& expr_ptr);
  std::unique_ptr<BaseStatistics> PropagateExpression(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>& expr_ptr);
  std::unique_ptr<BaseStatistics> PropagateExpression(
    BoundOperatorExpression& expr, std::unique_ptr<Expression>& expr_ptr);
  std::unique_ptr<BaseStatistics> PropagateInvoke(
    BoundFunctionExpression& invoke);

  std::unique_ptr<BaseStatistics> PropagateComparison(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>& expr_ptr);

  //! Try to execute aggregates using only the statistics if possible
  void TryExecuteAggregates(LogicalAggregate& op,
                            std::unique_ptr<LogicalOperator>& node_ptr);
  void ReplaceWithEmptyResult(std::unique_ptr<LogicalOperator>& node);

  bool ExpressionIsConstant(Expression& expr, const Value& val);
  bool ExpressionIsConstantOrNull(Expression& expr, const Value& val);

  std::unique_ptr<NodeStatistics> PropagateUnion(
    LogicalSetOperation& setop, std::unique_ptr<LogicalOperator>& node_ptr);

 private:
  Optimizer& optimizer;
  ClientContext& context;
  StatisticsPropagationMode mode;
  //! Reference to the owning pointer so root replacements remain visible
  std::unique_ptr<LogicalOperator>& root;
  //! The map of ColumnBinding -> statistics for the various nodes
  column_binding_map_t<std::unique_ptr<BaseStatistics>> statistics_map;
  optional_ptr<const std::vector<BaseStatistics>> lambda_columns;
  bool types_resolved = true;
  std::vector<std::reference_wrapper<std::unique_ptr<LogicalOperator>>> path;
  optional_ptr<LogicalOperator> uncompressed;
  //! The statistics of a materialized CTE definition, which hold for every
  //! reference to it
  struct CTEStatistics {
    //! Statistics of the columns emitted by the definition, by position
    std::vector<std::unique_ptr<BaseStatistics>> column_stats;
    //! Cardinality of the definition
    std::unique_ptr<NodeStatistics> node_stats;
  };
  //! The map of CTE index -> statistics of its definition
  irs::containers::FlatHashMap<TableIndex, CTEStatistics> cte_stats_map;
  //! Whether any expression, filter or join condition was removed, leaving
  //! columns that may now be unused
  bool removed_expressions = false;
  bool emptied_operators = false;
  //! Node stats for the current node
  std::unique_ptr<NodeStatistics> node_stats;
  //! Whether statistics changed which relations a filter depends on
  bool filter_bindings_changed = false;
  bool inside_try = false;
  //! False inside an expression without volatile parts, so that its parts
  //! aren't asked again
  bool may_be_volatile = true;
  bool statistics_hidden = false;
  bool whole_columns = false;
};

}  // namespace duckdb
