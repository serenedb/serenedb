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

#include <absl/cleanup/cleanup.h>

#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"

namespace duckdb {

void RowOperations::InitializeStates(TupleDataLayout& layout, Vector& addresses,
                                     const SelectionVector& sel, idx_t count) {
  if (count == 0) {
    return;
  }
  D_ASSERT(count <= STANDARD_VECTOR_SIZE);
  const auto pointers = FlatVector::GetData<data_ptr_t>(addresses);
  const auto& offsets = layout.GetOffsets();
  auto aggr_idx = layout.ColumnCount();
  data_ptr_t states[STANDARD_VECTOR_SIZE];
  for (const auto& aggr : layout.GetAggregates()) {
    const auto offset = offsets[aggr_idx++];
    if (sel.IsSet()) {
      for (idx_t i = 0; i < count; ++i) {
        states[i] = pointers[sel.get_index_unsafe(i)] + offset;
      }
    } else {
      for (idx_t i = 0; i < count; ++i) {
        states[i] = pointers[i] + offset;
      }
    }
    AggregateStateInput state_input(aggr.function, aggr.GetFunctionData());
    aggr.function.GetStateInitCallback()(state_input, states, count);
  }
}

void RowOperations::DestroyStates(RowOperationsState& state,
                                  const TupleDataLayout& layout,
                                  Vector& addresses) {
  auto count = addresses.size();
  if (count == 0) {
    return;
  }
  // Move to the first aggregate state
  VectorOperations::AddInPlace(
    addresses, UnsafeNumericCast<int64_t>(layout.GetAggrOffset()));
  for (const auto& aggr : layout.GetAggregates()) {
    if (aggr.function.HasStateDestructorCallback()) {
      AggregateInputData aggr_input_data(aggr, state.allocator);
      aggr.function.GetStateDestructorCallback()(addresses, aggr_input_data,
                                                 count);
    }
    // Move to the next aggregate state
    VectorOperations::AddInPlace(addresses,
                                 UnsafeNumericCast<int64_t>(aggr.payload_size));
  }
}

void RowOperations::UpdateStates(RowOperationsState& state,
                                 AggregateObject& aggr, Vector& addresses,
                                 DataChunk& payload, idx_t arg_idx,
                                 optional_ptr<const ClusteredAggr> clustered) {
  auto count = addresses.size();
  AggregateInputData aggr_input_data(aggr, state.allocator);
  auto cluster_update = aggr.function.GetStateClusterUpdateCallback();
  aggr_input_data.clustered = cluster_update ? clustered : nullptr;
  auto inputs = aggr.child_count ? payload.data.data() + arg_idx : nullptr;
  if (clustered && cluster_update) {
    cluster_update(inputs, aggr_input_data, aggr.child_count, *clustered,
                   count);
    return;
  }
  aggr.function.GetStateUpdateCallback()(inputs, aggr_input_data,
                                         aggr.child_count, addresses, count);
}

void RowOperations::UpdateFilteredStates(RowOperationsState& state,
                                         AggregateFilterData& filter_data,
                                         AggregateObject& aggr,
                                         Vector& addresses, DataChunk& payload,
                                         idx_t arg_idx) {
  idx_t count = filter_data.ApplyFilter(payload, arg_idx, aggr.child_count);
  if (count == 0) {
    return;
  }

  Vector filtered_addresses(addresses, filter_data.true_sel, count);
  filtered_addresses.Flatten();

  UpdateStates(state, aggr, filtered_addresses, filter_data.filtered_payload,
               arg_idx);
}

void RowOperations::UpdateStatesClustered(RowOperationsState& state,
                                          std::span<AggregateObject> aggregates,
                                          AggregateFilterDataSet* filter_set,
                                          const std::vector<idx_t>* filter,
                                          Vector& addresses, DataChunk& payload,
                                          ClusteredAggr& clustered,
                                          bool skip_addresses) {
  idx_t filter_idx = 0;
  idx_t payload_idx = 0;
  for (idx_t aggr_idx = 0; aggr_idx < aggregates.size(); aggr_idx++) {
    auto& aggr = aggregates[aggr_idx];
    const auto next_aggregate = [&] {
      payload_idx += aggr.child_count;
      if (aggr_idx + 1 == aggregates.size()) {
        return;
      }
      if (!skip_addresses) {
        VectorOperations::AddInPlace(addresses,
                                     NumericCast<int64_t>(aggr.payload_size));
      }
      clustered.AdvanceStates(aggr.payload_size);
    };
    if (filter &&
        (filter_idx >= filter->size() || aggr_idx < (*filter)[filter_idx])) {
      // Skip all the aggregates that are not in the filter
      next_aggregate();
      continue;
    }
    if (filter) {
      D_ASSERT(aggr_idx == (*filter)[filter_idx]);
    }

    if (aggr.aggr_type != AggregateType::DISTINCT && aggr.filter) {
      D_ASSERT(filter_set);
      RowOperations::UpdateFilteredStates(
        state, filter_set->GetFilterData(aggr_idx), aggr, addresses, payload,
        payload_idx);
    } else {
      UpdateStates(state, aggr, addresses, payload, payload_idx, clustered);
    }

    next_aggregate();
    if (filter) {
      filter_idx++;
    }
  }
}

void RowOperations::CombineStates(RowOperationsState& state,
                                  TupleDataLayout& layout, Vector& sources,
                                  Vector& targets,
                                  AggregateCombineType combine_type) {
  auto count = sources.size();
  if (count == 0) {
    return;
  }

  // Move to the first aggregate states
  VectorOperations::AddInPlace(
    sources, UnsafeNumericCast<int64_t>(layout.GetAggrOffset()));
  VectorOperations::AddInPlace(
    targets, UnsafeNumericCast<int64_t>(layout.GetAggrOffset()));

  // Keep track of the offset
  idx_t offset = layout.GetAggrOffset();

  // Subtract the offset to get back to the original position
  absl::Cleanup restore = [&] {
    VectorOperations::AddInPlace(sources, -UnsafeNumericCast<int64_t>(offset));
    VectorOperations::AddInPlace(targets, -UnsafeNumericCast<int64_t>(offset));
  };

  for (auto& aggr : layout.GetAggregates()) {
    D_ASSERT(aggr.function.HasStateCombineCallback());
    AggregateInputData aggr_input_data(aggr, state.allocator, combine_type);
    aggr.function.GetStateCombineCallback()(sources, targets, aggr_input_data,
                                            count);

    // Move to the next aggregate states
    VectorOperations::AddInPlace(sources,
                                 UnsafeNumericCast<int64_t>(aggr.payload_size));
    VectorOperations::AddInPlace(targets,
                                 UnsafeNumericCast<int64_t>(aggr.payload_size));

    // Increment the offset
    offset += aggr.payload_size;
  }
}

static void InitializeFinalizeLocalStates(
  RowOperationsState& state, std::span<const AggregateObject> aggregates) {
  // initialize the finalize local states once - they are re-used across all
  // finalize calls of this state
  if (state.local_states.size() < aggregates.size()) {
    state.local_states.resize(aggregates.size());
    for (idx_t i = 0; i < aggregates.size(); i++) {
      auto& callbacks = aggregates[i].function.GetCallbacks();
      if (callbacks.HasInitLocalStateFinalizeCallback()) {
        AggregateInputData aggr_input_data(aggregates[i], state.allocator);
        state.local_states[i] = callbacks.GetInitLocalStateFinalizeCallback()(
          aggr_input_data.function, aggr_input_data.bind_data);
      }
    }
  }
}

void RowOperations::FinalizeStates(RowOperationsState& state,
                                   const TupleDataLayout& layout,
                                   Vector& addresses, DataChunk& result,
                                   idx_t aggr_idx) {
  // Copy the addresses
  if (!state.addresses) {
    state.addresses = std::make_unique<Vector>(LogicalType::POINTER);
  }
  auto& addresses_copy = *state.addresses;
  VectorOperations::Copy(addresses, addresses_copy, result.size(), 0, 0);
  FlatVector::SetSize(addresses_copy, count_t(result.size()));

  // Move to the first aggregate state
  VectorOperations::AddInPlace(
    addresses_copy, UnsafeNumericCast<int64_t>(layout.GetAggrOffset()));

  auto& aggregates = layout.GetAggregates();
  InitializeFinalizeLocalStates(state, aggregates);
  for (idx_t i = 0; i < aggregates.size(); i++) {
    auto& target = result.data[aggr_idx + i];
    auto& aggr = aggregates[i];
    AggregateFinalizeInputData finalize_input_data(aggr, state.allocator,
                                                   state.local_states[i].get());
    aggr.function.GetStateFinalizeCallback()(
      addresses_copy, finalize_input_data, target, result.size(), 0);
    FlatVector::SetSize(target, count_t(result.size()));

    // Move to the next aggregate state
    VectorOperations::AddInPlace(addresses_copy,
                                 UnsafeNumericCast<int64_t>(aggr.payload_size));
  }
}

void RowOperations::FinalizeState(RowOperationsState& state,
                                  const TupleDataLayout& layout,
                                  Vector& addresses, idx_t aggr_idx,
                                  Vector& result) {
  if (!state.addresses) {
    state.addresses = std::make_unique<Vector>(LogicalType::POINTER);
  }
  const auto count = addresses.size();
  auto& addresses_copy = *state.addresses;
  VectorOperations::Copy(addresses, addresses_copy, count, 0, 0);
  FlatVector::SetSize(addresses_copy, count_t(count));
  VectorOperations::AddInPlace(
    addresses_copy, UnsafeNumericCast<int64_t>(
                      layout.GetOffsets()[layout.ColumnCount() + aggr_idx]));

  auto& aggregates = layout.GetAggregates();
  InitializeFinalizeLocalStates(state, aggregates);
  auto& aggr = aggregates[aggr_idx];
  AggregateFinalizeInputData finalize_input_data(
    aggr, state.allocator, state.local_states[aggr_idx].get());
  aggr.function.GetStateFinalizeCallback()(addresses_copy, finalize_input_data,
                                           result, count, 0);
  FlatVector::SetSize(result, count_t(count));
}

}  // namespace duckdb
