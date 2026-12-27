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

#include <algorithm>
#include <utility>

#include "iresearch/common/vector/flat_vector.hpp"

namespace duckdb {

static void UpdateClustered(const aggregate_cluster_update_t update,
                            const ClusteredAggr& clustered,
                            DataChunk& arguments, AggregateInputData& input) {
  input.clustered = &clustered;
  update(arguments.data.data(), input, arguments.ColumnCount(), clustered,
         arguments.size());
  input.clustered = nullptr;
}

void AggregateRuns::Update(const BoundAggregateFunction& function,
                           DataChunk& arguments, AggregateInputData& input,
                           const data_ptr_t state) {
  const auto count = arguments.size();
  if (const auto update = function.GetStateClusterUpdateCallback()) {
    ClusteredAggr clustered;
    clustered.SetSingleRun(state, count);
    UpdateClustered(update, clustered, arguments, input);
    return;
  }
  Vector states(Value::POINTER(CastPointerToValue(state)), count_t(count));
  function.GetStateUpdateCallback()(arguments.data.data(), input,
                                    arguments.ColumnCount(), states, count);
}

void AggregateRuns::Update(const BoundAggregateFunction& function,
                           DataChunk& arguments, AggregateInputData& input) {
  const auto count = std::exchange(runs, 0);
  if (count == 1) {
    Update(function, arguments, input, states[0]);
    return;
  }
  const auto rows = arguments.size();
  starts[count] = UnsafeNumericCast<sel_t>(rows);
  if (const auto update = function.GetStateClusterUpdateCallback()) {
    ClusteredAggr clustered;
    clustering.BuildRuns(clustered, starts.data(), count, states.data(), 0);
    UpdateClustered(update, clustered, arguments, input);
    return;
  }
  auto* const pointers = FlatVector::GetDataMutable<data_ptr_t>(row_states);
  for (idx_t run = 0; run < count; ++run) {
    std::fill(pointers + starts[run], pointers + starts[run + 1], states[run]);
  }
  FlatVector::SetSize(row_states, count_t(rows));
  function.GetStateUpdateCallback()(arguments.data.data(), input,
                                    arguments.ColumnCount(), row_states, rows);
}

}  // namespace duckdb
