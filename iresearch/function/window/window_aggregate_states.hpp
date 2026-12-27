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

#pragma once

#include <optional>

#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"
#include "iresearch/function/aggregate_state.hpp"

namespace duckdb {

struct WindowAggregateStates {
  WindowAggregateStates(ClientContext& client, const AggregateObject& aggr);

  //! The number of states
  idx_t GetCount() const { return states.size() / state_size; }
  data_ptr_t* GetData() {
    return FlatVector::GetDataMutable<data_ptr_t>(*statef);
  }
  data_ptr_t GetStatePtr(idx_t idx) { return states.data() + idx * state_size; }
  const_data_ptr_t GetStatePtr(idx_t idx) const {
    return states.data() + idx * state_size;
  }
  //! Initialise all the states
  void Initialize(idx_t count);
  //! Combine the states into the target
  void Combine(WindowAggregateStates& target);
  //! Finalize the states into an output vector
  void Finalize(Vector& result);
  //! Destroy the states
  void Destroy();

  //! The context to use for memory etc.
  ClientContext& client;
  //! A description of the aggregator
  const AggregateObject aggr;
  //! The size of each state
  const idx_t state_size;
  //! The allocator to use
  ArenaAllocator allocator;
  //! Data pointer that contains the state data
  std::vector<data_t> states;
  //! Reused result state container for the window functions
  std::unique_ptr<Vector> statef;
  std::optional<AggregateStates> live_states;
};

}  // namespace duckdb
