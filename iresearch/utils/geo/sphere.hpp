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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <numbers>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

inline constexpr double kRadian = std::numbers::pi / 180;
inline constexpr double kPole = 90;

class Sphere {
 public:
  struct Position {
    double longitude;
    double latitude;
    Direction height;
  };

  explicit Sphere(double radius) noexcept : _radius{radius} {}

  double Radius() const noexcept { return _radius; }

  Position At(double longitude, double latitude) const noexcept {
    return {longitude, latitude, Direction::OfDegrees(latitude)};
  }

  double Distance(const Position& from, const Position& to) const noexcept;

 private:
  double _radius;
};

Direction HalfTurn(double degrees) noexcept;

double AreaToEquator(const Direction& half_turn, const Direction& from,
                     const Direction& to) noexcept;

double BulgeOf(double turn) noexcept;

class SphereBox {
 public:
  void Begin(duckdb::GeometryShape shape, uint32_t parts) noexcept {
    _type = shape.type;
    _shell = shape.type == duckdb::GeometryType::POLYGON;
    _empty |= parts == 0;
  }

  void Part(const Vertices& vertices) noexcept;

  void End() noexcept {}

  const duckdb::GeometryExtent& Extent() const noexcept { return _extent; }
  uint32_t VertexCount() const noexcept { return _vertices; }
  bool HasEmpty() const noexcept { return _empty; }

 private:
  void AddPoints(const Vertices& vertices) noexcept;
  void AddLine(const Vertices& vertices) noexcept;
  void Add(Longitudes longitudes, double south, double north) noexcept;
  void AddHeights(const Vertices& vertices, duckdb::idx_t vertex) noexcept;

  duckdb::GeometryExtent _extent = duckdb::GeometryExtent::Empty();
  uint32_t _vertices = 0;
  duckdb::GeometryType _type = duckdb::GeometryType::INVALID;
  bool _shell = false;
  bool _empty = false;
};

uint32_t ExtendOnSphere(const duckdb::string_t& wkb,
                        duckdb::GeometryExtent& extent, bool& has_any_empty);

duckdb::GeometryExtent CoverArcs(const duckdb::GeometryExtent& vertices);

duckdb::GeometryExtent SphereToPlane(const duckdb::GeometryExtent& extent);

inline constexpr std::string_view kOnlyLonLat =
  "Only lon/lat coordinate systems are supported in geography";

std::optional<uint32_t> SridOf(std::string_view input);

bool HasProjectedSrid(std::string_view input);

inline constexpr std::string_view kOnlyFinite =
  "geography takes only finite coordinates";

[[noreturn]] void ThrowOffGlobe();

bool TryOntoGlobe(duckdb::string_t& shape, duckdb::StringHeap& heap,
                  std::string& error);

duckdb::string_t OntoGlobe(duckdb::string_t shape, duckdb::StringHeap& heap);

bool OntoGlobe(const duckdb::Vector& geometries, duckdb::idx_t count,
               duckdb::Vector& result,
               absl::FunctionRef<void(std::string_view error)> on_error);

}  // namespace irs::geo
