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

#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/nearest_edge.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

struct Nearest {
  bool IsNothing() const noexcept { return std::isinf(distance); }

  double distance = std::numeric_limits<double>::infinity();
  Point left{};
  Point right{};
};

[[noreturn]] void ThrowNegativeDistance();

class PlaneDistance {
 public:
  Nearest Between(const PlaneShape& left, const PlaneShape& right) {
    return Between(left, right, 0, std::numeric_limits<double>::infinity());
  }
  Nearest Between(const PlaneShape& left, const PlaneShape& right,
                  double enough, double farthest);

  bool Within(const PlaneShape& left, const PlaneShape& right,
              double distance) {
    return Between(left, right, distance, distance).distance <= distance;
  }

  static Nearest Farthest(const PlaneShape& left, const PlaneShape& right);

 private:
  struct Pair {
    double bound;
    EdgeTree::Node left;
    EdgeTree::Node right;
  };

  std::vector<Pair> _pairs;
};

class DistanceToPoint {
 public:
  DistanceToPoint(const Point& point, double enough, double farthest) noexcept;

  void Begin(duckdb::GeometryShape shape, uint32_t parts) noexcept;
  void Part(const Vertices& vertices) noexcept;
  void End() noexcept {}

  void ReadPrepared(const PlaneShape& shape, NearestEdge& edges);

  std::optional<double> Found() noexcept;

 private:
  void EndPolygon() noexcept;
  void Add(const Point& from, const Point& to, double squared) noexcept;
  void AddPoints(const Vertices& points) noexcept;
  void AddPath(const Vertices& path, bool is_ring) noexcept;

  Point _point;
  double _enough;
  double _farthest;
  double _limit;
  Point _from{};
  Point _to{};
  Role _role = Role::Point;
  bool _skips_holes = false;
  bool _is_inside = false;
  bool _is_met = false;
  bool _is_plain = true;
};

}  // namespace irs::geo
