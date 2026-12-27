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

#include <algorithm>
#include <array>

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {

class AggregateRuns {
 public:
  AggregateRuns() : _row_states{LogicalType::POINTER, STANDARD_VECTOR_SIZE} {
    _starts[0] = 0;
  }

  idx_t Runs() const { return _runs; }
  idx_t Rows() const { return _starts[_runs]; }
  idx_t Start(idx_t run) const { return _starts[run]; }

  void Clear() { _runs = 0; }

  void Add(data_ptr_t state, idx_t rows) {
    SDB_ASSERT(rows != 0 && Rows() + rows <= STANDARD_VECTOR_SIZE);
    _states[_runs] = state;
    _starts[_runs + 1] = UnsafeNumericCast<sel_t>(_starts[_runs] + rows);
    ++_runs;
  }

  void Update(const BoundAggregateFunction& function, AggregateInputData& input,
              Vector arguments[], idx_t argument_count) {
    const auto rows = Rows();
    const auto cluster_update =
      function.GetCallbacks().GetStateClusterUpdateCallback();
    if (cluster_update &&
        (_runs == 1 || rows >= _runs * ClusteredAggr::RUNLENGTH_THRESHOLD)) {
      ClusteredAggr clustered;
      if (_runs == 1) {
        clustered.SetSingleRun(_states[0], rows);
      } else {
        _clustered.BuildRuns(clustered, _starts.data(), _runs, _states.data(),
                             0);
      }
      input.clustered = &clustered;
      cluster_update(arguments, input, argument_count, clustered, rows);
      input.clustered = nullptr;
      return;
    }
    auto* row_states = FlatVector::GetDataMutable<data_ptr_t>(_row_states);
    if (_runs == 1) {
      _row_states.SetVectorType(VectorType::CONSTANT_VECTOR);
      row_states[0] = _states[0];
    } else {
      _row_states.SetVectorType(VectorType::FLAT_VECTOR);
      for (idx_t run = 0; run < _runs; ++run) {
        std::fill(row_states + _starts[run], row_states + _starts[run + 1],
                  _states[run]);
      }
    }
    FlatVector::SetSize(_row_states, count_t(rows));
    function.GetCallbacks().GetStateUpdateCallback()(
      arguments, input, argument_count, _row_states, rows);
  }

 private:
  idx_t _runs = 0;
  std::array<sel_t, STANDARD_VECTOR_SIZE + 1> _starts;
  std::array<data_ptr_t, STANDARD_VECTOR_SIZE> _states;
  Vector _row_states;
  ClusteredAggrState _clustered;
};

}  // namespace duckdb
