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

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/arrow.hpp"

namespace duckdb {

class ArrowType;

struct GeoArrowStorage {
  enum class Kind : uint8_t {
    Binary,
    Text,
    Shapes,
    Union,
    Collections,
  };

  void ToShapes(Vector& storage, idx_t count, Vector& result) const;

  LogicalType type;
  GeometryShape shape{};
  Kind kind = Kind::Binary;
};

std::unique_ptr<ArrowType> GeoArrowType(std::string_view name,
                                        const ArrowSchema& schema,
                                        std::string_view metadata);
std::string GeoArrowMetadata(const LogicalType& type);

}  // namespace duckdb
