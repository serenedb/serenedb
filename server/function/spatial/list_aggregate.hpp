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

#include <utility>
#include <vector>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/aggregate/list_aggregate.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {

using geo_lists_t = void (*)(const Vector& lists, idx_t count, Vector& result,
                             const FunctionData* data);

template<typename Function>
void ForEachShape(const irs::geo::GeometryRows& rows, const list_entry_t& list,
                  Function&& function) {
  for (auto at = list.offset; at != list.offset + list.length; ++at) {
    if (rows.IsValid(at)) {
      function(irs::geo::GeometryRow{rows, at});
    }
  }
}

template<geo_lists_t OfLists>
void ExecuteGeoLists(DataChunk& args, ExpressionState&, Vector& result) {
  OfLists(args.data[0], args.size(), result, nullptr);
}

struct GeoListState {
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
    OfLists(lists, count, result, input.bind_data.get());
    return;
  }
  Vector rows{result.GetType(), count};
  OfLists(lists, count, rows, input.bind_data.get());
  VectorOperations::Copy(rows, result, count, 0, offset);
}

struct GeoAggregateTraits {
  bind_aggregate_function_t bind = GeoTypes::PropagateCRS;
  LogicalType result = LogicalType::GEOMETRY();
  std::vector<GeoParameter> others;
};

template<geo_lists_t OfLists>
AggregateFunction GeoListAggregate(GeometryAxes reads,
                                   GeoAggregateTraits traits = {}) {
  AggregateFunction function{
    {},
    std::move(traits.result),
    AggregateFunction::StateSize<ListAggState>,
    AggregateFunction::StateInitialize<ListAggState, GeoListState>,
    ListUpdateFunction<true>,
    ListCombineFunction<GeoListState>,
    FinalizeGeoLists<OfLists>,
    ListClusterUpdate<true>,
    traits.bind};
  AddParameters(function.GetSignature(), {Geom()});
  AddParameters(function.GetSignature(), std::move(traits.others));
  function.SetFallible();
  function.SetReadAxes(reads);
  return function;
}

}  // namespace duckdb
