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

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/aggregate_function.hpp"

namespace duckdb {

class AggregateRuns {
 public:
  static void Update(const BoundAggregateFunction& function,
                     DataChunk& arguments, AggregateInputData& input,
                     data_ptr_t state);

  void Clear() { runs = 0; }
  void Add(const idx_t row, const data_ptr_t state) {
    starts[runs] = UnsafeNumericCast<sel_t>(row);
    states[runs++] = state;
  }
  void Update(const BoundAggregateFunction& function, DataChunk& arguments,
              AggregateInputData& input);

 private:
  idx_t runs = 0;
  std::array<sel_t, STANDARD_VECTOR_SIZE + 1> starts;
  std::array<data_ptr_t, STANDARD_VECTOR_SIZE> states;
  Vector row_states{LogicalType::POINTER};
  ClusteredAggrState clustering;
};

}  // namespace duckdb
