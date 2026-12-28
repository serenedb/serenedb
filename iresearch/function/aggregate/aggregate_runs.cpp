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

#include "iresearch/function/aggregate/aggregate_runs.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>

#include "iresearch/common/vector/flat_vector.hpp"

namespace duckdb {

void AggregateRuns::Update(const BoundAggregateFunction& function,
                           DataChunk& arguments, AggregateInputData& input,
                           const data_ptr_t state) {
  const auto count = arguments.size();
  if (const auto update = function.GetStateClusterUpdateCallback()) {
    ClusteredAggr clustered;
    clustered.SetSingleRun(state, count);
    update(arguments.data.data(), input, arguments.ColumnCount(), clustered,
           count);
    return;
  }
  Vector states(Value::POINTER(CastPointerToValue(state)), count_t(count));
  function.GetStateUpdateCallback()(arguments.data.data(), input,
                                    arguments.ColumnCount(), states, count);
}

void AggregateRuns::Update(const BoundAggregateFunction& function,
                           DataChunk& arguments, AggregateInputData& input) {
  const absl::Cleanup clear = [&] { runs.clear(); };
  const auto count = arguments.size();
  if (const auto update = function.GetStateClusterUpdateCallback()) {
    const ClusteredAggr clustered{runs, clustering};
    update(arguments.data.data(), input, arguments.ColumnCount(), clustered,
           count);
    return;
  }
  if (runs.size() == 1) {
    Update(function, arguments, input, runs.front().state);
    return;
  }
  auto* const states = FlatVector::GetDataMutable<data_ptr_t>(row_states);
  for (const auto& run : runs) {
    std::fill_n(states + run.begin, run.count, run.state);
  }
  FlatVector::SetSize(row_states, count_t(count));
  function.GetStateUpdateCallback()(arguments.data.data(), input,
                                    arguments.ColumnCount(), row_states, count);
}

}  // namespace duckdb
