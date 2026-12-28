////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>

namespace duckdb {

enum class GeometryType : uint8_t {
  INVALID = 0,
  POINT = 1,
  LINESTRING = 2,
  POLYGON = 3,
  MULTIPOINT = 4,
  MULTILINESTRING = 5,
  MULTIPOLYGON = 6,
  GEOMETRYCOLLECTION = 7,
};

enum class VertexType : uint8_t {
  XY = 0,
  XYZ = 1,
  XYM = 2,
  XYZM = 3,
};

struct GeometryShape {
  GeometryType type = GeometryType::INVALID;
  VertexType vertex = VertexType::XY;

  explicit operator bool() const noexcept {
    return type != GeometryType::INVALID;
  }
  bool operator==(const GeometryShape&) const = default;
};

}  // namespace duckdb
