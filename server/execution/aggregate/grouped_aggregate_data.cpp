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

#include "server/execution/aggregate/grouped_aggregate_data.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/state_spilling.hpp"

namespace duckdb {

bool GroupedAggregateData::KeepsValues() const {
  return absl::c_any_of(bindings,
                        [](const BoundAggregateExpression* aggregate) {
                          const auto& function = aggregate->Function();
                          return function.HasStateDestructorCallback() ||
                                 AggregateStateSpilling::MayUseArena(
                                   function, aggregate->BindInfo().get());
                        });
}

bool GroupedAggregateData::CanLimitGroups(
  std::span<const std::unique_ptr<Expression>> groups,
  std::span<const std::unique_ptr<Expression>> aggregates) {
  if (groups.empty()) {
    return false;
  }
  for (auto& aggregate : aggregates) {
    auto& bound = downCast<BoundAggregateExpression>(*aggregate);
    if (bound.GetOrderBys()) {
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

GroupedAggregateData::GroupedAggregateData(
  std::vector<std::unique_ptr<Expression>> groups_p,
  std::vector<std::unique_ptr<Expression>> expressions,
  GroupLimit group_limit_p)
  : groups(std::move(groups_p)),
    aggregates(std::move(expressions)),
    group_limit(std::move(group_limit_p)) {
  for (const auto& group : groups) {
    group_types.push_back(group->GetReturnType());
  }
  std::vector<LogicalType> payload_types_filters;
  for (const auto& expr : aggregates) {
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Aggregate function ",
                SQLQuotedIdentifier::ToString(aggr.Function().GetName()),
                " is missing a combine method"));
    }
  }
  payload_types.append_range(payload_types_filters);
}

}  // namespace duckdb
