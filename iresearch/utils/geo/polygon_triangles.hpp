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
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/sites.hpp"
#include "iresearch/utils/geo/triangulation.hpp"
#include "iresearch/utils/math/random_engine.hpp"

namespace irs::geo {

class PolygonTriangles {
 public:
  explicit PolygonTriangles(std::string_view function) noexcept
    : _function{function} {}

  template<typename OnTriangle>
  void ForEach(const PlaneShape& shape, OnTriangle&& on_triangle) {
    shape.CheckCoordinates(_function);
    ForEachPolygon(shape.Runs(), [&](std::span<const Run> polygon) {
      Triangulate(shape, polygon);
      for (uint32_t triangle = 0; triangle != _mesh.Triangles(); ++triangle) {
        if (_depths[triangle] > 0) {
          on_triangle(3 * triangle);
        }
      }
      return true;
    });
  }

  const Triangulation& Mesh() const noexcept { return _mesh; }
  double ZAt(uint32_t site) const noexcept { return _sites.ZAt(site); }

 private:
  void Triangulate(const PlaneShape& shape, std::span<const Run> polygon);

  std::string_view _function;
  Sites _sites;
  Triangulation _mesh;
  std::vector<int32_t> _depths;
};

class Scatter {
 public:
  explicit Scatter(std::string_view function) noexcept : _triangles{function} {}

  bool Read(const PlaneShape& areas);
  Point Next(duckdb::RandomEngine& random) const;

 private:
  struct Corners {
    Point a;
    Point b;
    Point c;
  };

  PolygonTriangles _triangles;
  std::vector<Corners> _corners;
  std::vector<double> _areas;
};

}  // namespace irs::geo
