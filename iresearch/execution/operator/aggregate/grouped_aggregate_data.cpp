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

#include "iresearch/execution/operator/aggregate/grouped_aggregate_data.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <limits>

#include "iresearch/execution/aggregate_state_spilling.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

idx_t GroupedAggregateData::GroupCount() const { return groups.size(); }

const std::vector<std::vector<ProjectionIndex>>&
GroupedAggregateData::GetGroupingFunctions() const {
  return grouping_functions;
}

bool GroupedAggregateData::KeepsValues() const {
  return absl::c_any_of(bindings,
                        [](const BoundAggregateExpression* aggregate) {
                          const auto& function = aggregate->Function();
                          return function.HasStateDestructorCallback() ||
                                 AggregateStateSpilling::MayUseArena(
                                   function, aggregate->BindInfo().get());
                        });
}

bool GroupedAggregateData::CombinesInPlace() const {
  return !KeepsValues() &&
         absl::c_none_of(
           bindings, [](const BoundAggregateExpression* aggregate) {
             return aggregate->Function().HasExportAggregateStateCallback();
           });
}

double GroupedAggregateData::MostGroups(const GroupingSet& grouping_set) const {
  double most_groups = 1;
  for (const auto group : grouping_set) {
    const auto stats = group_stats.empty() ? nullptr : group_stats[group].get();
    double min;
    double max;
    if (!stats || !stats->GetType().IsIntegral() ||
        !NumericStats::TryCastRange(*stats, min, max)) {
      return std::numeric_limits<double>::infinity();
    }
    most_groups *= max - min + 1 + stats->CanHaveNull();
  }
  return most_groups;
}

bool GroupedAggregateData::CanLimitGroups(
  const std::vector<std::unique_ptr<Expression>>& groups,
  const std::vector<std::unique_ptr<Expression>>& aggregates,
  const std::vector<GroupingSet>& grouping_sets, bool has_grouping_functions) {
  if (groups.empty() || grouping_sets.size() > 1 || has_grouping_functions ||
      (!grouping_sets.empty() && grouping_sets[0].size() != groups.size())) {
    return false;
  }
  for (auto& aggregate : aggregates) {
    auto& bound = downCast<BoundAggregateExpression>(*aggregate);
    if (bound.IsDistinct() || bound.GetOrderBys()) {
      return false;
    }
  }
  return true;
}

bool GroupedAggregateData::LimitFitsInMemory(ClientContext& context,
                                             const idx_t limit) {
  static constexpr idx_t MEMORY_PER_GROUP = 32;
  return limit <=
         BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() /
           MEMORY_PER_GROUP;
}

idx_t GroupedAggregateData::MostUnpartitionedGroups(ClientContext& context,
                                                    const bool keys_in_order) {
  static constexpr idx_t MOST_GROUPS_PER_THREAD = 200000;
  static constexpr idx_t FEW_THREADS = 2;
  static constexpr idx_t MOST_GROUPS = 1000000;
  const auto threads = TaskScheduler::QueryThreads(context);
  if (keys_in_order) {
    return MOST_GROUPS_PER_THREAD;
  }
  return threads <= FEW_THREADS ? threads * MOST_GROUPS_PER_THREAD
                                : MOST_GROUPS;
}

static bool CutsPartOfGroups(ClientContext& context, const idx_t limit,
                             const idx_t groups, const idx_t few_threads) {
  const auto most = TaskScheduler::QueryThreads(context) <= few_threads
                      ? groups / 3 * 2
                      : groups / 2;
  return limit <= most &&
         GroupedAggregateData::LimitFitsInMemory(context, limit);
}

bool GroupedAggregateData::LimitCutsGroups(ClientContext& context,
                                           const idx_t limit,
                                           const idx_t groups) {
  return limit <= MostUnpartitionedGroups(context) ||
         CutsPartOfGroups(context, limit, groups, 2);
}

bool GroupedAggregateData::TopCutsGroups(ClientContext& context,
                                         const idx_t limit, const idx_t groups,
                                         const bool keys_in_order) {
  return limit <= MostUnpartitionedGroups(context, keys_in_order) ||
         CutsPartOfGroups(context, limit, groups, 1);
}

void GroupedAggregateData::InitializeGroupby(
  std::vector<std::unique_ptr<Expression>> groups,
  std::vector<std::unique_ptr<Expression>> expressions,
  std::vector<std::vector<ProjectionIndex>> grouping_functions) {
  InitializeGroupbyGroups(std::move(groups));
  std::vector<LogicalType> payload_types_filters;

  SetGroupingFunctions(grouping_functions);

  filter_count = 0;
  for (auto& expr : expressions) {
    D_ASSERT(expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE);
    D_ASSERT(expr->IsAggregate());
    auto& aggr = downCast<BoundAggregateExpression>(*expr);
    bindings.push_back(&aggr);

    aggregate_return_types.push_back(aggr.GetReturnType());
    for (auto& child : aggr.GetChildren()) {
      payload_types.push_back(child->GetReturnType());
    }
    if (aggr.GetFilter()) {
      filter_count++;
      payload_types_filters.push_back(aggr.GetFilter()->GetReturnType());
    }
    if (!aggr.Function().HasStateCombineCallback()) {
      throw InternalException(
        "Aggregate function %s is missing a combine method",
        aggr.Function().GetName());
    }
    aggregates.push_back(std::move(expr));
  }
  for (const auto& pay_filters : payload_types_filters) {
    payload_types.push_back(pay_filters);
  }
}

void GroupedAggregateData::InitializeDistinct(
  const std::unique_ptr<Expression>& aggregate,
  const std::vector<std::unique_ptr<Expression>>* groups_p) {
  auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
  D_ASSERT(aggr.IsDistinct());

  // Add the (empty in ungrouped case) groups of the aggregates
  InitializeDistinctGroups(groups_p);

  // bindings.push_back(&aggr);
  filter_count = 0;
  aggregate_return_types.push_back(aggr.GetReturnType());
  for (idx_t i = 0; i < aggr.GetChildren().size(); i++) {
    auto& child = aggr.GetChildren()[i];
    group_types.push_back(child->GetReturnType());
    groups.push_back(child->Copy());
    payload_types.push_back(child->GetReturnType());
    if (aggr.GetFilter()) {
      filter_count++;
    }
  }
  if (!aggr.Function().HasStateCombineCallback()) {
    throw InternalException("Aggregate function %s is missing a combine method",
                            aggr.Function().GetName());
  }
}

void GroupedAggregateData::InitializeDistinctGroups(
  const std::vector<std::unique_ptr<Expression>>* groups_p) {
  if (!groups_p) {
    return;
  }
  for (auto& expr : *groups_p) {
    group_types.push_back(expr->GetReturnType());
    groups.push_back(expr->Copy());
  }
}

void GroupedAggregateData::InitializeGroupbyGroups(
  std::vector<std::unique_ptr<Expression>> groups) {
  // Add all the expressions of the group by clause
  for (auto& expr : groups) {
    group_types.push_back(expr->GetReturnType());
  }
  this->groups = std::move(groups);
}

void GroupedAggregateData::SetGroupingFunctions(
  std::vector<std::vector<ProjectionIndex>>& functions) {
  grouping_functions.reserve(functions.size());
  for (idx_t i = 0; i < functions.size(); i++) {
    grouping_functions.push_back(std::move(functions[i]));
  }
}

}  // namespace duckdb
