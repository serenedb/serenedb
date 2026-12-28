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

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/aggregate/list_aggregate.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/spatial/spatial_types.hpp"

namespace duckdb {

using geo_lists_t = void (*)(const Vector& lists, idx_t count, Vector& result);

template<geo_lists_t OfLists>
void ExecuteGeoLists(DataChunk& args, ExpressionState&, Vector& result) {
  OfLists(args.data[0], args.size(), result);
}

struct GeoListState {
  static bool IgnoreNull() { return true; }

  static LogicalType GetElementType(AggregateInputData& input) {
    return input.function.GetArguments()[0];
  }
};

template<geo_lists_t OfLists>
void FinalizeGeoLists(Vector& states_vector, AggregateFinalizeInputData& input,
                      Vector& result, idx_t count, idx_t offset) {
  const auto states = states_vector.Values<ListAggState*>();
  std::vector<LinkedList> parts;
  parts.reserve(count);
  for (idx_t row = 0; row != count; ++row) {
    parts.push_back(states[row].GetValue()->linked_list);
  }
  const auto& type = input.function.GetArguments()[0];
  ListSegmentFunctions functions;
  GetSegmentDataFunctions(functions, type);
  Vector lists{LogicalType::LIST(type), count};
  functions.BuildLists(parts, lists, 0);
  FlatVector::SetSize(lists, count);
  if (offset == 0) {
    OfLists(lists, count, result);
    return;
  }
  Vector rows{result.GetType(), count};
  OfLists(lists, count, rows);
  VectorOperations::Copy(rows, result, count, 0, offset);
}

template<geo_lists_t OfLists>
AggregateFunction GeoListAggregate() {
  AggregateFunction function{
    {},
    LogicalType::GEOMETRY(),
    AggregateFunction::StateSize<ListAggState>,
    AggregateFunction::StateInitialize<ListAggState, GeoListState>,
    ListUpdateFunction<true>,
    ListCombineFunction<GeoListState>,
    FinalizeGeoLists<OfLists>,
    ListClusterUpdate<true>,
    GeoTypes::PropagateCRS};
  function.GetSignature().AddParameter("geom", LogicalType::GEOMETRY());
  function.SetFallible();
  return function;
}

}  // namespace duckdb
