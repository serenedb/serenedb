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

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>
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

inline constexpr std::array<std::string_view, 8> kStandardShapeNames{
  "ST_Geometry",     "ST_Point",
  "ST_LineString",   "ST_Polygon",
  "ST_MultiPoint",   "ST_MultiLineString",
  "ST_MultiPolygon", "ST_GeometryCollection",
};

constexpr std::string_view StandardNameOf(GeometryType type) noexcept {
  return kStandardShapeNames[std::to_underlying(type)];
}

constexpr std::string_view CamelNameOf(GeometryType type) noexcept {
  return StandardNameOf(type).substr(std::string_view{"ST_"}.size());
}

constexpr std::string_view NameOf(GeometryType type) noexcept {
  constexpr std::array<std::string_view, kStandardShapeNames.size()> kNames{
    "GEOMETRY",   "POINT",           "LINESTRING",   "POLYGON",
    "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION",
  };
  return kNames[std::to_underlying(type)];
}

constexpr bool IsPointLike(GeometryType type) noexcept {
  return type == GeometryType::POINT || type == GeometryType::MULTIPOINT;
}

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

class GeometryAxes {
 public:
  constexpr GeometryAxes() noexcept = default;

  static constexpr GeometryAxes None() noexcept { return GeometryAxes{0}; }
  static constexpr GeometryAxes OfBits(uint8_t bits) noexcept {
    return GeometryAxes{bits};
  }
  static constexpr GeometryAxes Of(size_t axis) noexcept {
    return GeometryAxes{static_cast<uint8_t>(1 << axis)};
  }
  static constexpr GeometryAxes Of(VertexType vertex) noexcept {
    return GeometryAxes{
      static_cast<uint8_t>(0b11 | std::to_underlying(vertex) << 2)};
  }

  constexpr bool Has(size_t axis) const noexcept { return _bits >> axis & 1; }
  constexpr bool Has(GeometryAxes other) const noexcept {
    return (_bits & other._bits) == other._bits;
  }

  constexpr GeometryAxes operator|(GeometryAxes other) const noexcept {
    return GeometryAxes{static_cast<uint8_t>(_bits | other._bits)};
  }
  constexpr GeometryAxes operator&(GeometryAxes other) const noexcept {
    return GeometryAxes{static_cast<uint8_t>(_bits & other._bits)};
  }
  constexpr GeometryAxes& operator|=(GeometryAxes other) noexcept {
    return *this = *this | other;
  }
  constexpr bool operator==(const GeometryAxes&) const noexcept = default;

  constexpr uint8_t Bits() const noexcept { return _bits; }

 private:
  explicit constexpr GeometryAxes(uint8_t bits) noexcept : _bits{bits} {}

  uint8_t _bits = 0b1111;
};

struct GeometryLayout {
  uint8_t lists = 0;
  VertexType vertex = VertexType::XY;

  bool operator==(const GeometryLayout&) const = default;
};

}  // namespace duckdb
