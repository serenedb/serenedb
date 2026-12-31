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

#include <absl/algorithm/container.h>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/execution/collection/row_operations.hpp"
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

bool BaseAggregateHashTable::OnlyCountsRows(
  std::span<const AggregateObject> aggregates) {
  return AllAggregatesClustered(aggregates) &&
         absl::c_all_of(aggregates, [](const AggregateObject& aggregate) {
           return aggregate.child_count == 0;
         });
}

idx_t BaseAggregateHashTable::CountAggregatesClustered(
  std::span<const AggregateObject> aggregates) {
  idx_t count = 0;
  for (auto& aggregate : aggregates) {
    if (!aggregate.filter && aggregate.function.GathersRows() &&
        aggregate.function.GetStateClusterUpdateCallback()) {
      count++;
    }
  }
  return count;
}

void BaseAggregateHashTable::UpdateOneGroup(RowOperationsState& row_state,
                                            uintptr_t address, idx_t count,
                                            DataChunk& payload,
                                            const std::vector<idx_t>* filter,
                                            bool all_clustered) {
  if (!group_address) {
    group_address.emplace(LogicalType::POINTER, 1);
    group_address->SetVectorType(VectorType::CONSTANT_VECTOR);
  }
  *ConstantVector::GetData<uintptr_t>(*group_address) = address;
  FlatVector::SetSize(*group_address, count);
  ClusteredAggr clustered;
  clustered.SetSingleRun(reinterpret_cast<data_ptr_t>(address), count);
  RowOperations::UpdateAggregates(row_state, layout_ptr->GetAggregates(),
                                  &filter_set, filter, *group_address, payload,
                                  clustered, all_clustered);
}

}  // namespace duckdb
