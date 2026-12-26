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

#include "iresearch/function/window/window_aggregate_states.hpp"

namespace duckdb {

WindowAggregateStates::WindowAggregateStates(ClientContext& client,
                                             const AggregateObject& aggr)
  : client(client),
    aggr(aggr),
    state_size(aggr.function.GetStateSize(aggr.GetFunctionData())),
    allocator(Allocator::Get(client)) {}

void WindowAggregateStates::Initialize(idx_t count) {
  // Don't leak - every Initialize must be matched with a Destroy
  D_ASSERT(states.empty());

  states.resize(count * state_size);
  statef = std::make_unique<Vector>(LogicalType::POINTER, count);
  SetStateAddresses(*statef, states.data(), state_size, count);
  live_states.emplace(aggr.function, aggr.GetFunctionData(), *statef, count,
                      allocator);

  // Prevent conversion of results to constants
  statef->SetVectorType(VectorType::FLAT_VECTOR);
}

void WindowAggregateStates::Combine(WindowAggregateStates& target) {
  AggregateInputData aggr_input_data(aggr, allocator,
                                     AggregateCombineType::ALLOW_DESTRUCTIVE);
  aggr.function.GetStateCombineCallback()(*statef, *target.statef,
                                          aggr_input_data, GetCount());
}

void WindowAggregateStates::Finalize(Vector& result) {
  AggregateFinalizeInputData aggr_input_data(aggr, allocator);
  aggr.function.GetStateFinalizeCallback()(*statef, aggr_input_data, result,
                                           GetCount(), 0);
}

void WindowAggregateStates::Destroy() {
  live_states.reset();
  states.clear();
}

}  // namespace duckdb
