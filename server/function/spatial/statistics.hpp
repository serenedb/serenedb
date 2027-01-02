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

#include <cstddef>
#include <cstdint>
#include <memory>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

FilterPropagateResult PruneByPairs(const FunctionStatisticsPruneInput& input);

std::unique_ptr<BaseStatistics> DistanceStatistics(
  ClientContext& context, FunctionStatisticsInput& input);

enum class OtherShapes : uint8_t {
  AreNull,
  Fail,
};

std::unique_ptr<BaseStatistics> OrdinateStatistics(
  FunctionStatisticsInput& input, size_t axis, OtherShapes others);

template<size_t Axis>
std::unique_ptr<BaseStatistics> OrdinateStatistics(
  ClientContext&, FunctionStatisticsInput& input) {
  return OrdinateStatistics(input, Axis, OtherShapes::Fail);
}

std::unique_ptr<BaseStatistics> BoundStatistics(FunctionStatisticsInput& input,
                                                size_t axis);

template<size_t Axis>
std::unique_ptr<BaseStatistics> BoundStatistics(
  ClientContext&, FunctionStatisticsInput& input) {
  return BoundStatistics(input, Axis);
}

}  // namespace duckdb
