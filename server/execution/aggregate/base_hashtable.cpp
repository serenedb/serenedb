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

#include "server/execution/aggregate/base_hashtable.hpp"

#include "iresearch/io/buffer/manager.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {

BaseAggregateHashTable::BaseAggregateHashTable(
  ClientContext& context, Allocator& allocator,
  std::span<const AggregateObject> aggregates,
  std::vector<LogicalType> payload_types_p)
  : allocator(allocator),
    buffer_manager(BufferManager::GetBufferManager(context)),
    layout_ptr(std::make_shared<TupleDataLayout>()),
    payload_types(std::move(payload_types_p)) {
  filter_set.Initialize(context, aggregates, payload_types);
}

bool BaseAggregateHashTable::AllAggregatesClustered(
  std::span<const AggregateObject> aggregates) {
  if (aggregates.empty()) {
    return false;
  }
  for (auto& aggregate : aggregates) {
    if (aggregate.filter ||
        !aggregate.function.GetStateClusterUpdateCallback()) {
      return false;
    }
  }
  return true;
}

idx_t BaseAggregateHashTable::CountAggregatesClustered(
  std::span<const AggregateObject> aggregates) {
  idx_t count = 0;
  for (auto& aggregate : aggregates) {
    if (!aggregate.filter &&
        aggregate.function.GetStateClusterUpdateCallback()) {
      count++;
    }
  }
  return count;
}

}  // namespace duckdb
