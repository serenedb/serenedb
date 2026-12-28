////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <utility>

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

enum class GeometryModel : uint8_t {
  PLANE,
  SPHERE,
};

constexpr bool HasZ(VertexType type) {
  return type == VertexType::XYZ || type == VertexType::XYZM;
}

constexpr bool HasM(VertexType type) {
  return type == VertexType::XYM || type == VertexType::XYZM;
}

constexpr uint32_t GetDimensions(VertexType type) {
  return 2 + HasZ(type) + HasM(type);
}

struct GeometryShape {
  GeometryType type = GeometryType::INVALID;
  VertexType vertex = VertexType::XY;

  static constexpr GeometryShape Of(uint8_t code) noexcept {
    return {
      .type = GeometryType{static_cast<uint8_t>(code & 7)},
      .vertex = VertexType{static_cast<uint8_t>(code >> 3)},
    };
  }

  constexpr uint8_t Code() const noexcept {
    return static_cast<uint8_t>(std::to_underlying(type) |
                                std::to_underlying(vertex) << 3);
  }

  bool operator==(const GeometryShape&) const = default;
};

struct GeometryLayout {
  uint8_t lists = 0;
  VertexType vertex = VertexType::XY;

  bool operator==(const GeometryLayout&) const = default;
};

}  // namespace duckdb
