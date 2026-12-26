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

#include "iresearch/execution/base_aggregate_hashtable.hpp"

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {

BaseAggregateHashTable::BaseAggregateHashTable(
  ClientContext& context, Allocator& allocator,
  const std::vector<AggregateObject>& aggregates,
  std::vector<LogicalType> payload_types_p)
  : allocator(allocator),
    buffer_manager(BufferManager::GetBufferManager(context)),
    layout_ptr(std::make_shared<TupleDataLayout>()),
    payload_types(std::move(payload_types_p)) {
  filter_set.Initialize(context, aggregates, payload_types);
}

bool BaseAggregateHashTable::AllAggregatesClustered(
  const std::vector<AggregateObject>& aggregates) {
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
  const std::vector<AggregateObject>& aggregates) {
  idx_t count = 0;
  for (auto& aggregate : aggregates) {
    if (!aggregate.filter &&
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
  RowOperations::UpdateStatesClustered(row_state, layout_ptr->GetAggregates(),
                                       &filter_set, filter, *group_address,
                                       payload, clustered, all_clustered);
}

}  // namespace duckdb
