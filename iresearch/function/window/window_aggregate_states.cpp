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
  auto state_ptr = states.data();

  statef = std::make_unique<Vector>(LogicalType::POINTER, count);
  {
    auto state_f_data = FlatVector::Writer<data_ptr_t>(*statef, count);
    for (idx_t i = 0; i < count; ++i, state_ptr += state_size) {
      state_f_data.WriteValue(state_ptr);
    }
  }
  AggregateStateInput state_input(aggr.function, aggr.GetFunctionData());
  aggr.function.GetStateInitCallback()(state_input, GetData(), count);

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
  if (states.empty()) {
    return;
  }

  AggregateInputData aggr_input_data(aggr, allocator);
  if (aggr.function.HasStateDestructorCallback()) {
    aggr.function.GetStateDestructorCallback()(*statef, aggr_input_data,
                                               GetCount());
  }

  states.clear();
}

}  // namespace duckdb
