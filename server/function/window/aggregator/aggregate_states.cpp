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

#include "server/function/window/aggregator/aggregate_states.hpp"

namespace duckdb {

WindowAggregateStates::WindowAggregateStates(ClientContext& client,
                                             const AggregateObject& aggr)
  : client(client),
    aggr(aggr),
    state_size(aggr.function.GetStateSize(aggr.GetFunctionData())),
    allocator(Allocator::Get(client)),
    states(Allocator::Get(client)) {}

void WindowAggregateStates::Initialize(idx_t count) {
  // Don't leak - every Initialize must be matched with a Destroy
  D_ASSERT(states.empty());

  allocator.Reset();
  states.resize(count * state_size);
  statef = std::make_unique<Vector>(LogicalType::POINTER, count);
  SetStateAddresses(*statef, states.data(), state_size, count);
  live_states.emplace(aggr.function, aggr.GetFunctionData(), *statef, count,
                      allocator);

  // Prevent conversion of results to constants
  statef->SetVectorType(VectorType::FLAT_VECTOR);
}

void WindowAggregateStates::Combine(const data_ptr_t target) {
  D_ASSERT(GetCount() == 1);
  Vector targets(LogicalType::POINTER, 1);
  *FlatVector::GetDataMutable<data_ptr_t>(targets) = target;
  FlatVector::SetSize(targets, count_t(1));
  AggregateInputData aggr_input_data(aggr, allocator,
                                     AggregateCombineType::ALLOW_DESTRUCTIVE);
  aggr.function.GetStateCombineCallback()(*statef, targets, aggr_input_data, 1);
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
