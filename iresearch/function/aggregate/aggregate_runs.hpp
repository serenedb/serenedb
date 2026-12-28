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

#include <vector>

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/aggregate_function.hpp"

namespace duckdb {

class AggregateRuns {
 public:
  static void Update(const BoundAggregateFunction& function,
                     DataChunk& arguments, AggregateInputData& input,
                     data_ptr_t state);

  idx_t Size() const { return runs.size(); }
  void Add(const idx_t begin, const idx_t count, const data_ptr_t state) {
    runs.push_back({state, nullptr, 0, count, begin});
  }
  void Update(const BoundAggregateFunction& function, DataChunk& arguments,
              AggregateInputData& input);

 private:
  std::vector<ClusteredAggr::GroupRun> runs;
  Vector row_states{LogicalType::POINTER};
  ClusteredAggrState clustering;
};

}  // namespace duckdb
