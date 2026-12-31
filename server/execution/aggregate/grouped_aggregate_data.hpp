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

#include "iresearch/types/statistics/base.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/parser/group_by_node.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/operator/group_limit.hpp"

namespace duckdb {

class GroupedAggregateData {
 public:
  static idx_t MostUnpartitionedGroups(ClientContext& context,
                                       bool keys_in_order = false);

  GroupedAggregateData() {}
  //! The groups
  std::vector<std::unique_ptr<Expression>> groups;
  //! The set of GROUPING functions
  std::vector<std::vector<ProjectionIndex>> grouping_functions;
  //! The group types
  std::vector<LogicalType> group_types;
  std::vector<std::unique_ptr<BaseStatistics>> group_stats;

  //! The aggregates that have to be computed
  std::vector<std::unique_ptr<Expression>> aggregates;
  //! The payload types
  std::vector<LogicalType> payload_types;
  //! The aggregate return types
  std::vector<LogicalType> aggregate_return_types;
  //! Pointers to the aggregates
  std::vector<BoundAggregateExpression*> bindings;
  idx_t filter_count;
  GroupLimit group_limit;
  std::vector<bool> unread_groups;
  bool counts_groups = false;
  optional_idx minimum_aggregate;
  int64_t minimum = 0;
  ExpressionType minimum_comparison = ExpressionType::INVALID;
  Value minimum_value;
  bool copies_texts = true;

 public:
  idx_t GroupCount() const { return groups.size(); }
  bool StopsAtLimit() const {
    return aggregates.empty() && group_limit.TakesFirstGroups();
  }
  bool KeepsValues() const;
  bool ReadsGroup(const idx_t group) const {
    return unread_groups.empty() || group_limit.limit.IsValid() ||
           !unread_groups[group];
  }

  const std::vector<std::vector<ProjectionIndex>>& GetGroupingFunctions()
    const {
    return grouping_functions;
  }

  static bool CanLimitGroups(
    std::span<const std::unique_ptr<Expression>> groups,
    std::span<const std::unique_ptr<Expression>> aggregates,
    std::span<const GroupingSet> grouping_sets, bool has_grouping_functions);
  static bool LimitFitsInMemory(ClientContext& context, idx_t limit);
  static bool LimitCutsGroups(ClientContext& context, idx_t limit,
                              idx_t groups);
  static bool TopCutsGroups(ClientContext& context, idx_t limit, idx_t groups,
                            bool keys_in_order);

  void InitializeGroupby(
    std::vector<std::unique_ptr<Expression>> groups,
    std::vector<std::unique_ptr<Expression>> expressions,
    std::vector<std::vector<ProjectionIndex>> grouping_functions);

  //! Initialize a GroupedAggregateData object for use with distinct aggregates
  void InitializeDistinct(
    const std::unique_ptr<Expression>& aggregate,
    const std::vector<std::unique_ptr<Expression>>* groups_p);

 private:
  void InitializeDistinctGroups(
    const std::vector<std::unique_ptr<Expression>>* groups);
  void InitializeGroupbyGroups(std::vector<std::unique_ptr<Expression>> groups);
  void SetGroupingFunctions(std::span<std::vector<ProjectionIndex>> functions);
};

}  // namespace duckdb
