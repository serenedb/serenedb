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
#include <iresearch/common/types/geometry.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/common/types/vector.hpp>
#include <numbers>
#include <string_view>

#include "iresearch/geo/geometry_rows.hpp"

namespace irs::geo {

inline constexpr double kRadian = std::numbers::pi / 180;
inline constexpr double kPole = 90;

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

bool HasProjectedSrid(std::string_view input);

duckdb::string_t OntoGlobe(const duckdb::string_t& wkb,
                           duckdb::StringHeap& heap);

void OntoGlobe(const duckdb::Vector& geometries, duckdb::idx_t count,
               duckdb::Vector& result);

}  // namespace irs::geo
