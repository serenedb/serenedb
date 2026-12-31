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

#include <cmath>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

inline constexpr double kPole = 90;

class Sphere {
 public:
  struct Position {
    double longitude;
    double latitude;
    Turn height;
  };

  explicit Sphere(double radius) noexcept : _radius{radius} {}

  double Radius() const noexcept { return _radius; }

  IRS_FORCE_INLINE Position At(double longitude,
                               double latitude) const noexcept {
    return {longitude, latitude, Turn::OfDegrees(latitude)};
  }

  IRS_FORCE_INLINE double Distance(const Position& from,
                                   const Position& to) const noexcept {
    return GreatArc{from.height, to.height, DegreesBetween(from, to) * kRadian}
             .length *
           _radius;
  }

  void Distances(std::span<const Point> from, std::span<const Point> to,
                 double* lengths) const noexcept;
  void Lengths(const double* xs, const double* ys, size_t edges,
               double* lengths) const noexcept;

 private:
  double _radius;
};

IRS_FORCE_INLINE inline double AreaToEquator(double turn, const Turn& from,
                                             const Turn& to) noexcept {
  const auto half = Turn::OfDegrees(turn / 2);
  const auto from_part = 1 + from.cos;
  const auto to_part = 1 + to.cos;
  return 2 * Arctangent(half.sin * (from.sin * to_part + to.sin * from_part),
                        half.cos * (from_part * to_part + from.sin * to.sin));
}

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
