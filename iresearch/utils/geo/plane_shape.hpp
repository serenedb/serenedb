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
#include <limits>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/edge_tree.hpp"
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

struct Crossings {
  bool odd;
  bool on_edge;
};

Crossings Cross(const Edges& edges, const Point& point) noexcept;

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

template<typename OnPolygon>
void ForEachPolygon(std::span<const Run> runs, OnPolygon&& on_polygon) {
  for (size_t at = 0; at != runs.size();) {
    if (runs[at].role != Role::Shell) {
      ++at;
      continue;
    }
    auto end = at + 1;
    while (end != runs.size() && runs[end].role == Role::Hole) {
      ++end;
    }
    if (!on_polygon(runs.subspan(at, end - at))) {
      return;
    }
    at = end;
  }
}

class AreaLocator {
 public:
  void Clear() noexcept {
    _located = 0;
    _stripes.reset();
  }

  InAreas Locate(std::span<const Run> rings, const double* xs, const double* ys,
                 const Box& bounds, const Point& point,
                 std::optional<uint32_t> skipped = std::nullopt);
  void Prepare(std::span<const Run> rings, const double* xs, const double* ys,
               const Box& bounds);

 private:
  std::optional<Stripes> _stripes;
  uint32_t _located = 0;
};

class PlaneShape {
 public:
  PlaneShape() = default;
  explicit PlaneShape(const GeometryRow& row) { Read(row); }

  void Read(const GeometryRow& row);
  void Clear();

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices);
  void End() noexcept {}

  bool IsEmpty() const noexcept { return _runs.empty(); }
  bool HasAreas() const noexcept { return _has_areas; }
  bool HasLines() const noexcept { return _has_lines; }
  bool HasPoints() const noexcept { return _has_points; }
  bool HasZ() const noexcept { return _has_z; }
  bool HasNaN() const noexcept { return _has_nan; }
  bool IsFinite() const noexcept {
    return !_has_nan && (IsEmpty() || _bounds.IsFinite());
  }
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
  const double* Zs() const noexcept { return _has_z ? _zs.data() : nullptr; }
  double ZAt(uint32_t vertex) const noexcept {
    return _has_z ? _zs[vertex] : std::numeric_limits<double>::quiet_NaN();
  }

  uint32_t PolygonalCount() const noexcept { return _polygonals; }

  double Area() const noexcept;

  void CheckFinite(const char* function) const;

  const EdgeTree& Tree() const;

  void PrepareToShare() const;

  Location Locate(const Point& point) const {
    return LocateInAreas(point, std::nullopt).Merged();
  }

  InAreas LocateInAreas(const Point& point,
                        std::optional<uint32_t> skipped) const {
    return _has_areas
             ? _locator.Locate(_runs, Xs(), Ys(), _bounds, point, skipped)
             : InAreas{};
  }

  bool IsCounterClockwise(uint32_t run) const;

 protected:
  bool _keeps_z = false;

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
  ScratchVector<double> _zs;
  Box _bounds = Box::Nothing();
  mutable std::vector<Turn> _turns;
  mutable EdgeTree _tree;
  mutable AreaLocator _locator;
  uint32_t _elements = 0;
  uint32_t _polygonals = 0;
  uint32_t _polygons_left = 0;
  mutable bool _has_tree = false;
  bool _has_areas = false;
  bool _has_lines = false;
  bool _has_points = false;
  bool _has_z = false;
  bool _has_nan = false;
  Role _role = Role::Point;
  bool _skipped = false;
};

[[noreturn]] void ThrowNotFinite(const char* function);
[[noreturn]] void ThrowCrossesItself(const char* function, const Point& near);

class PlaneShapeZ : public PlaneShape {
 public:
  PlaneShapeZ() noexcept { _keeps_z = true; }
};

}  // namespace irs::geo
