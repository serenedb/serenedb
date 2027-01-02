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

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/nearest_leaves.hpp"
#include "iresearch/utils/geo/space_box.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct TimedPoint {
  friend TimedPoint operator+(const TimedPoint& a,
                              const TimedPoint& b) noexcept {
    return {a.place + b.place, a.m + b.m};
  }
  friend TimedPoint operator-(const TimedPoint& a,
                              const TimedPoint& b) noexcept {
    return {a.place - b.place, a.m - b.m};
  }
  friend TimedPoint operator*(double factor, const TimedPoint& a) noexcept {
    return {factor * a.place, factor * a.m};
  }

  double Dot(const TimedPoint& other) const noexcept {
    return place.Dot(other.place) + m * other.m;
  }

  SpacePoint place;
  double m;
};

enum class SpaceAxes : uint8_t {
  Z,
  M,
  ZAndM,
};

class SpaceShape {
 public:
  using EdgesInSpace = EdgeTreeOf<SpaceBox>;

  struct Run {
    uint32_t first;
    uint32_t size;
    Role role;
  };

  struct Face {
    SpaceBox box;
    SpacePoint origin;
    SpacePoint normal;
    uint32_t first_run;
    uint32_t rings;
  };

  void Read(const GeometryRow& row, SpaceAxes axes);

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices);
  void End() noexcept {}

  bool IsEmpty() const noexcept { return _runs.empty(); }
  uint32_t VertexCount() const noexcept {
    return static_cast<uint32_t>(_xs.size());
  }

  SpacePoint At(uint32_t vertex) const noexcept {
    return {_xs[vertex], _ys[vertex], _zs[vertex]};
  }
  TimedPoint TimedAt(uint32_t vertex) const noexcept {
    return {At(vertex), _ms[vertex]};
  }
  std::span<const Run> Runs() const noexcept { return _runs; }
  std::span<const Face> Faces() const noexcept { return _faces; }
  const EdgesInSpace& Tree() const;

  bool IsOver(const Face& face, const SpacePoint& point) const noexcept;

 private:
  void AddRun(Role role, uint32_t first);
  void AddFace();

  ScratchVector<double> _xs;
  ScratchVector<double> _ys;
  ScratchVector<double> _zs;
  ScratchVector<double> _ms;
  std::vector<Run> _runs;
  std::vector<Face> _faces;
  mutable EdgesInSpace _tree;
  mutable bool _has_tree = false;
  Role _role = Role::Point;
  SpaceAxes _axes = SpaceAxes::Z;
  uint32_t _rings_left = 0;
  uint32_t _first_ring = 0;
};

struct SpaceNearest {
  bool IsNothing() const noexcept { return std::isinf(distance); }

  double distance = std::numeric_limits<double>::infinity();
  SpacePoint left{};
  SpacePoint right{};
};

class SpaceDistance {
 public:
  SpaceNearest Between(const SpaceShape& left, const SpaceShape& right,
                       double enough = 0);
  SpaceNearest Farthest(const SpaceShape& left, const SpaceShape& right);
  double BetweenTimed(const SpaceShape& left, const SpaceShape& right);

 private:
  std::vector<LeafPair> _pairs;
  std::vector<EdgeTreeParts::Node> _open;
};

}  // namespace irs::geo
