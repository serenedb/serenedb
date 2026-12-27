////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <atomic>

#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"
#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/utils/default_init_allocator.hpp"

namespace duckdb {

class WindowTreeStates {
 public:
  WindowTreeStates(ClientContext& client, const AggregateObject& aggr);
  ~WindowTreeStates();

  WindowTreeStates(const WindowTreeStates&) = delete;
  WindowTreeStates& operator=(const WindowTreeStates&) = delete;

  void Allocate(const idx_t count) { states.resize(count * state_size); }
  void Initialize(SharedSteps& steps, idx_t step);

  data_ptr_t GetStatePtr(const idx_t idx) {
    return states.data() + idx * state_size;
  }
  const_data_ptr_t GetStatePtr(const idx_t idx) const {
    return states.data() + idx * state_size;
  }

 private:
  idx_t Count() const { return states.size() / state_size; }
  template<typename OP>
  void VisitBatches(idx_t begin, idx_t end, OP&& op);

  const AggregateObject aggr;
  const idx_t state_size;
  ArenaAllocator allocator;
  irs::ScratchVector<data_t> states;
  std::atomic<bool> initialized{false};
};

}  // namespace duckdb
