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

#include "iresearch/types/logical_type.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/window/partition.hpp"
#include "server/function/window_function.hpp"

namespace duckdb {

template<typename Partition>
WindowFunction GeoWindow(LogicalType result,
                         std::vector<GeoParameter> parameters,
                         window_bind_function_t bind = nullptr) {
  auto function = PartitionWindow<Partition>::Function(std::move(result), bind);
  AddParameters(function.GetSignature(), std::move(parameters));
  return function;
}

}  // namespace duckdb
