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

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

idx_t GroupedAggregateData::GroupCount() const { return groups.size(); }

const std::vector<std::vector<ProjectionIndex>>&
GroupedAggregateData::GetGroupingFunctions() const {
  return grouping_functions;
}

namespace {

bool HasUncollatedComparison(const LogicalType& type, bool collated) {
  const bool parts_collated = collated && !ExpressionBinder::HasOwnOrder(type);
  if (StructType::IsStruct(type)) {
    return absl::c_any_of(
      StructType::GetChildTypes(type), [&](const auto& field) {
        return HasUncollatedComparison(field.second, parts_collated);
      });
  }
  switch (type.id()) {
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::BIT:
    case LogicalTypeId::VARIANT:
      return !collated;
    case LogicalTypeId::LIST:
      return HasUncollatedComparison(ListType::GetChildType(type),
                                     parts_collated);
    case LogicalTypeId::ARRAY:
      return HasUncollatedComparison(ArrayType::GetChildType(type),
                                     parts_collated);
    case LogicalTypeId::MAP:
      return HasUncollatedComparison(MapType::KeyType(type), false) ||
             HasUncollatedComparison(MapType::ValueType(type), false);
    case LogicalTypeId::UNION:
      for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
        if (HasUncollatedComparison(UnionType::GetMemberType(type, i), false)) {
          return true;
        }
      }
      return false;
    default:
      return false;
  }
}

}  // namespace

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

bool GroupedAggregateData::LimitCutsGroups(ClientContext& context,
                                           const idx_t limit,
                                           const idx_t group_count) {
  return limit <= MAXIMUM_UNPARTITIONED_GROUPS ||
         limit <= group_count / TaskScheduler::QueryThreads(context);
}

bool GroupedAggregateData::SortKeysMatchValues(
  const std::vector<std::unique_ptr<Expression>>& keys) {
  for (auto& key : keys) {
    if (!SortKeysMatchValues(key->GetReturnType())) {
      return false;
    }
  }
  return true;
}

bool GroupedAggregateData::SortKeysMatchValues(const LogicalType& type) {
  return !HasUncollatedComparison(type, true);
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
