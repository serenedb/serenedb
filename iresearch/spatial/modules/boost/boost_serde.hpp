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

#include "iresearch/spatial/modules/boost/boost_geometry.hpp"

namespace duckdb {

struct BoostSerde {
  // Boost.Geometry is strictly 2D: Z and M are dropped on read and never
  // written back.
  static BoostGeometry Deserialize(const char* buffer, size_t buffer_size);
  static size_t GetRequiredSize(const BoostGeometry& geom);
  static void Serialize(const BoostGeometry& geom, char* buffer,
                        size_t buffer_size);
};

}  // namespace duckdb
