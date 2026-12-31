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

#include "server/execution/aggregate/distinct_aggregate_data.hpp"

#include <absl/algorithm/container.h>

#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {
namespace {

bool HaveSameArguments(const BoundAggregateExpression& left,
                       const BoundAggregateExpression& right) {
  return absl::c_equal(
    left.GetChildren(), right.GetChildren(),
    [](const auto& left_child, const auto& right_child) {
      return downCast<BoundReferenceExpression>(*left_child).Index() ==
             downCast<BoundReferenceExpression>(*right_child).Index();
    });
}

}  // namespace

std::unique_ptr<DistinctAggregateCollectionInfo>
DistinctAggregateCollectionInfo::Create(
  const std::vector<std::unique_ptr<Expression>>& aggregates) {
  std::vector<Table> tables;
  for (idx_t i = 0; i < aggregates.size(); i++) {
    const auto& aggregate = downCast<BoundAggregateExpression>(*aggregates[i]);
    if (!aggregate.IsDistinct()) {
      continue;
    }
    const auto& filter = aggregate.GetFilter();
    const auto shared = absl::c_find_if(tables, [&](const Table& table) {
      return Expression::Equals(filter, table.filter) &&
             HaveSameArguments(aggregate,
                               downCast<BoundAggregateExpression>(
                                 *aggregates[table.aggregates[0]]));
    });
    if (shared != tables.end()) {
      shared->aggregates.push_back(i);
      continue;
    }
    tables.push_back({
      .aggregates = {i},
      .filter = filter ? filter->Copy() : nullptr,
    });
  }
  if (tables.empty()) {
    return nullptr;
  }
  return std::make_unique<DistinctAggregateCollectionInfo>(aggregates,
                                                           std::move(tables));
}

DistinctAggregateData::DistinctAggregateData(
  const DistinctAggregateCollectionInfo& info, const GroupingSet& groups,
  const std::vector<std::unique_ptr<Expression>>* group_expressions,
  TupleDataValidityType distinct_validity)
  : grouping_sets(info.tables.size(), groups), info(info) {
  const idx_t group_by_size = group_expressions ? group_expressions->size() : 0;
  grouped_aggregate_data.reserve(info.tables.size());
  radix_tables.reserve(info.tables.size());
  for (idx_t table_idx = 0; table_idx < info.tables.size(); table_idx++) {
    const auto& expression =
      info.aggregates[info.tables[table_idx].aggregates[0]];
    const auto child_count =
      downCast<BoundAggregateExpression>(*expression).GetChildren().size();
    // The grouping set contains the indices of the chunk that correspond to the
    // data vector that will be used to figure out in which bucket the payload
    // should be put
    auto& grouping_set = grouping_sets[table_idx];
    for (idx_t set_idx = 0; set_idx < child_count; set_idx++) {
      grouping_set.insert(ProjectionIndex(set_idx + group_by_size));
    }
    // Create the hashtable for the aggregate
    const auto& data = grouped_aggregate_data.emplace_back(
      std::make_unique<GroupedAggregateData>());
    data->InitializeDistinct(expression, group_expressions);
    radix_tables.push_back(std::make_unique<RadixPartitionedHashTable>(
      grouping_set, *data, distinct_validity));
  }
}

DistinctAggregateLocalState::DistinctAggregateLocalState(
  const DistinctAggregateData& data, ExecutionContext& context) {
  const auto table_count = data.radix_tables.size();
  D_ASSERT(table_count != 0);
  radix_states.reserve(table_count);
  filters.reserve(table_count);
  for (idx_t table_idx = 0; table_idx < table_count; table_idx++) {
    radix_states.push_back(
      data.radix_tables[table_idx]->GetLocalSinkState(context));
    const auto& filter = data.info.tables[table_idx].filter;
    filters.push_back(filter ? std::make_unique<ExpressionExecutor>(
                                 context.client, *filter)
                             : nullptr);
    if (filter && !selected.IsSet()) {
      selected.Initialize(STANDARD_VECTOR_SIZE);
    }
  }
}

//! Stateful data for the distinct aggregates

DistinctAggregateState::DistinctAggregateState(
  const DistinctAggregateData& data, ClientContext& client,
  const AggregateInput& input)
  : data(data) {
  radix_states.reserve(data.radix_tables.size());
  for (const auto& radix_table : data.radix_tables) {
    radix_states.push_back(radix_table->GetGlobalSinkState(client, input));
  }
}

void DistinctAggregateState::Sink(ExecutionContext& context, DataChunk& chunk,
                                  DistinctAggregateLocalState& lstate,
                                  InterruptState& interrupt_state) {
  DataChunk empty_chunk;
  for (idx_t table_idx = 0; table_idx < radix_states.size(); table_idx++) {
    const auto& radix_table = *data.radix_tables[table_idx];
    OperatorSinkInput sink_input{*radix_states[table_idx],
                                 *lstate.radix_states[table_idx],
                                 interrupt_state};
    auto& filter = lstate.filters[table_idx];
    if (!filter) {
      radix_table.Sink(context, chunk, sink_input, empty_chunk, {});
      continue;
    }
    const auto count = filter->SelectExpression(chunk, lstate.selected);
    if (count != 0) {
      radix_table.SinkSelected(context, chunk, lstate.selected, count,
                               sink_input);
    }
  }
}

void DistinctAggregateState::Combine(ExecutionContext& context,
                                     DistinctAggregateLocalState& lstate) {
  for (idx_t table_idx = 0; table_idx < radix_states.size(); table_idx++) {
    data.radix_tables[table_idx]->Combine(context, *radix_states[table_idx],
                                          *lstate.radix_states[table_idx]);
  }
}

void DistinctAggregateState::Finalize(ClientContext& context) {
  for (idx_t table_idx = 0; table_idx < radix_states.size(); table_idx++) {
    data.radix_tables[table_idx]->Finalize(context, *radix_states[table_idx]);
  }
}

void DistinctAggregateState::ResetLocalState(
  ExecutionContext& context, DistinctAggregateLocalState& lstate) {
  for (idx_t table_idx = 0; table_idx < radix_states.size(); table_idx++) {
    data.radix_tables[table_idx]->ResetLocalSinkState(
      context, *radix_states[table_idx], *lstate.radix_states[table_idx]);
  }
}

DistinctAggregateScan::DistinctAggregateScan(ClientContext& context,
                                             DistinctAggregateState& state)
  : _state(state) {
  const auto& radix_tables = state.data.radix_tables;
  _sources.reserve(radix_tables.size());
  for (idx_t table_idx = 0; table_idx < radix_tables.size(); table_idx++) {
    const auto& radix_table = *radix_tables[table_idx];
    _max_threads += radix_table.MaxThreads(*state.radix_states[table_idx]);
    _sources.push_back(radix_table.GetGlobalSourceState(context));
  }
}

}  // namespace duckdb
