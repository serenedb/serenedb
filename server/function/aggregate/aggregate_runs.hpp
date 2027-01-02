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

#include <array>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

class AggregateRuns {
 public:
  static void Update(const BoundAggregateFunction& function,
                     DataChunk& arguments, AggregateInputData& input,
                     data_ptr_t state);

  void Add(const idx_t begin, const idx_t count, const data_ptr_t state) {
    SDB_ASSERT(size < runs.size());
    auto& run = runs[size++];
    run.state = state;
    run.begin = begin;
    run.count = count;
  }
  void Update(const BoundAggregateFunction& function, DataChunk& arguments,
              AggregateInputData& input);

 private:
  idx_t size = 0;
  std::array<ClusteredAggr::GroupRun, ClusteredAggr::MAX_RUNS> runs;
  Vector row_states{LogicalType::POINTER};
  ClusteredAggrState clustering;
};

}  // namespace duckdb
