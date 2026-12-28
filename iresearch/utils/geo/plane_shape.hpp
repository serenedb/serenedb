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
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

enum class Role : uint8_t {
  Point,
  Line,
  Shell,
  Hole,
};

enum class Location : uint8_t {
  Interior,
  Boundary,
  Exterior,
};

struct Run {
  bool IsRing() const noexcept {
    return role == Role::Shell || role == Role::Hole;
  }

  Box box;
  uint32_t first;
  uint32_t size;
  uint32_t element;
  uint32_t polygonal;
  Role role;
};

struct Edges {
  Point From(uint32_t edge) const noexcept { return {x0[edge], y0[edge]}; }
  Point To(uint32_t edge) const noexcept { return {x1[edge], y1[edge]}; }

  const double* x0;
  const double* y0;
  const double* x1;
  const double* y1;
  uint32_t count;
};

class EdgeTree {
 public:
  static constexpr uint32_t kFanout = 8;

  struct Leaf {
    uint32_t first;
    uint32_t run;
    uint32_t edges;
    bool connected;
  };

  struct Node {
    uint32_t level;
    uint32_t at;
  };

  void Build(std::span<const Run> runs, const double* xs, const double* ys);

  Node Root() const noexcept {
    return {static_cast<uint32_t>(_levels.size()) - 1, 0};
  }

  const Box& BoxOf(const Node& node) const noexcept {
    return _boxes[_levels[node.level] + node.at];
  }

  const Leaf& LeafOf(const Node& node) const noexcept {
    SDB_ASSERT(node.level == 0);
    return _leaves[node.at];
  }

  template<typename OnChild>
  void ForEachChild(const Node& node, OnChild&& on_child) const {
    SDB_ASSERT(node.level != 0);
    const auto level = node.level - 1;
    const auto end = _levels[node.level] - _levels[level];
    const auto first = node.at * kFanout;
    for (auto at = first; at != std::min(first + kFanout, end); ++at) {
      on_child(Node{level, at});
    }
  }

 private:
  std::vector<Leaf> _leaves;
  std::vector<Box> _boxes;
  std::vector<uint32_t> _levels;
};

struct InAreas {
  Location Merged() const noexcept {
    if (inside) {
      return Location::Interior;
    }
    return boundaries == 0 ? Location::Exterior : Location::Boundary;
  }

  bool inside = false;
  uint32_t boundaries = 0;
};

class Stripes {
 public:
  Stripes(std::span<const Run> runs, const double* xs, const double* ys,
          const Box& bounds);

  InAreas Locate(const Point& point,
                 std::optional<uint32_t> skipped) const noexcept;

 private:
  struct Group {
    uint32_t first;
    uint32_t edges;
    uint32_t polygonal;
  };

  uint32_t StripeOf(double y) const noexcept {
    const auto stripe = (y - _low) * _per_unit;
    return stripe > 0 ? static_cast<uint32_t>(
                          std::min(stripe, static_cast<double>(_last)))
                      : 0;
  }

  double _low;
  double _per_unit;
  uint32_t _last;
  std::vector<uint32_t> _stripes;
  std::vector<Group> _groups;
  ScratchVector<double> _edges;
  uint32_t _capacity;
};

class PlaneShape {
 public:
  PlaneShape() = default;
  explicit PlaneShape(const GeometryRow& row) { Read(row); }

  void Read(const GeometryRow& row);

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices);
  void End() noexcept {}

  bool IsEmpty() const noexcept { return _runs.empty(); }
  bool HasAreas() const noexcept { return _has_areas; }
  bool HasNaN() const noexcept { return _has_nan; }
  const Box& Bounds() const noexcept { return _bounds; }
  std::span<const Run> Runs() const noexcept { return _runs; }
  uint32_t VertexCount() const noexcept {
    return static_cast<uint32_t>(_xs.size());
  }

  const double* Xs() const noexcept { return _xs.data(); }
  const double* Ys() const noexcept { return _ys.data(); }
  Point At(uint32_t vertex) const noexcept {
    return {_xs[vertex], _ys[vertex]};
  }

  uint32_t PolygonalCount() const noexcept { return _polygonals; }

  const EdgeTree& Tree() const;

  Location Locate(const Point& point) const {
    return LocateInAreas(point, std::nullopt).Merged();
  }

  InAreas LocateInAreas(const Point& point,
                        std::optional<uint32_t> skipped) const;

  bool IsCounterClockwise(uint32_t run) const;

 private:
  enum class Turn : uint8_t {
    Unknown,
    Clockwise,
    CounterClockwise,
  };

  void DropRepeated(uint32_t first);

  std::vector<Run> _runs;
  ScratchVector<double> _xs;
  ScratchVector<double> _ys;
  Box _bounds = Box::Nothing();
  mutable std::vector<Turn> _turns;
  mutable EdgeTree _tree;
  mutable std::optional<Stripes> _stripes;
  mutable uint32_t _located = 0;
  uint32_t _elements = 0;
  uint32_t _polygonals = 0;
  uint32_t _polygons_left = 0;
  mutable bool _has_tree = false;
  bool _has_areas = false;
  bool _has_nan = false;
  Role _role = Role::Point;
  bool _skipped = false;
};

}  // namespace irs::geo
