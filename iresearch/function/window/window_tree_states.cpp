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

#include "iresearch/function/window/window_tree_states.hpp"

#include <array>

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/utils/math_utils.hpp"

namespace duckdb {

WindowTreeStates::WindowTreeStates(ClientContext& client,
                                   const AggregateObject& aggr)
  : aggr(aggr),
    state_size(aggr.function.GetStateSize(aggr.GetFunctionData())),
    allocator(Allocator::Get(client)),
    states(Allocator::Get(client)) {}

WindowTreeStates::~WindowTreeStates() {
  if (!initialized.load(std::memory_order_relaxed) ||
      !aggr.function.HasStateDestructorCallback()) {
    return;
  }
  AggregateInputData aggr_input_data(aggr, allocator);
  VisitBatches(0, Count(), [&](Vector& batch, const idx_t count) {
    aggr.function.GetStateDestructorCallback()(batch, aggr_input_data, count);
  });
}

void WindowTreeStates::Initialize(SharedSteps& steps, const idx_t step) {
  static constexpr idx_t UNIT_STATES = 16 * STANDARD_VECTOR_SIZE;
  steps.Run(
    step, irs::math::DivCeil64(Count(), UNIT_STATES), [&](const idx_t unit) {
      const auto begin = unit * UNIT_STATES;
      AggregateStateInput state_input(aggr.function, aggr.GetFunctionData());
      VisitBatches(begin, std::min<idx_t>(begin + UNIT_STATES, Count()),
                   [&](Vector& batch, const idx_t count) {
                     aggr.function.GetStateInitCallback()(
                       state_input,
                       FlatVector::GetDataMutable<data_ptr_t>(batch), count);
                   });
    });
  initialized.store(true, std::memory_order_relaxed);
}

template<typename OP>
void WindowTreeStates::VisitBatches(const idx_t begin, const idx_t end,
                                    OP&& op) {
  std::array<data_ptr_t, STANDARD_VECTOR_SIZE> pointers;
  Vector batch(LogicalType::POINTER, data_ptr_cast(pointers.data()),
               pointers.size());
  for (auto first = begin; first < end; first += STANDARD_VECTOR_SIZE) {
    const auto count = std::min<idx_t>(end - first, STANDARD_VECTOR_SIZE);
    for (idx_t i = 0; i < count; ++i) {
      pointers[i] = GetStatePtr(first + i);
    }
    FlatVector::SetSize(batch, count);
    op(batch, count);
  }
}

}  // namespace duckdb
