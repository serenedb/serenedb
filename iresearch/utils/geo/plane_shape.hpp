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
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

[[noreturn]] void ThrowUnusable(double number, std::string_view function);

inline void CheckNumber(double number, std::string_view function) {
  if (!(std::abs(number) <= kLargestCoordinate)) {
    ThrowUnusable(number, function);
  }
}

[[noreturn]] void ThrowCrossesItself(std::string_view function,
                                     const Point& near);

enum class Heights : uint8_t {
  Drop,
  Keep,
};

enum class UnknownCorners : uint8_t {
  Split,
  Span,
};

class PlaneShape {
 public:
  PlaneShape() = default;
  explicit PlaneShape(Heights heights,
                      UnknownCorners unknown = UnknownCorners::Split) noexcept
    : _keeps_z{heights == Heights::Keep},
      _spans_unknown{unknown == UnknownCorners::Span} {}
  explicit PlaneShape(const GeometryRow& row) { Read(row); }

  void Read(const GeometryRow& row);
  void Append(std::span<const PlaneShape* const> parts, Parallel parallel);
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

  double Area() const;
  double AreaOf(std::span<const Run> runs) const noexcept;

  void CheckCoordinates(std::string_view function,
                        double most = kLargestCoordinate) const;

  const EdgeTree& Tree() const;
  bool HasTree() const noexcept { return _has_tree; }

  void PrepareToShare() const;

  Location Locate(const Point& point) const {
    return LocateInAreas(point, std::nullopt).Merged();
  }

  bool HoldsPoint(const Point& point) const;
  bool IsOnLine(const Point& point) const;

  const Stripes* PreparedStripes() const noexcept {
    return _locator.Prepared();
  }

  InAreas LocateInAreas(const Point& point,
                        std::optional<uint32_t> skipped) const {
    return _has_areas
             ? _locator.Locate(_runs, Xs(), Ys(), _bounds, point, skipped)
             : InAreas{};
  }

  bool IsCounterClockwise(uint32_t run) const;
  bool TurnsCounterClockwise(const Run& ring) const noexcept;

 private:
  enum class Turn : uint8_t {
    Unknown,
    Clockwise,
    CounterClockwise,
  };

  void DropRepeated(uint32_t first);
  void Resize(uint32_t vertices);
  bool AddRun(Role role, uint32_t first);
  void AddKnown(Role role, uint32_t first);

  std::vector<Run> _runs;
  ScratchVector<double> _xs;
  ScratchVector<double> _ys;
  ScratchVector<double> _zs;
  Box _bounds = Box::Nothing();
  mutable std::vector<Turn> _turns;
  mutable EdgeTree _tree;
  mutable AreaLocator _locator;
  mutable std::optional<double> _area;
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
  bool _keeps_z = false;
  bool _spans_unknown = false;
};

inline bool AreHuge(const PlaneShape& left, const PlaneShape& right) noexcept {
  const auto magnitude =
    std::max(left.Bounds().Magnitude(), right.Bounds().Magnitude());
  return magnitude > kLargestCoordinate && std::isfinite(magnitude);
}

struct RingsWithInside {
  void Begin(duckdb::GeometryShape kind, uint32_t parts) {
    shape.Begin(kind, parts);
  }

  void Part(const Vertices& ring) {
    constexpr uint32_t kFewestTurns = 3;
    uint32_t turns = 0;
    for (duckdb::idx_t at = 1; at < ring.size(); ++at) {
      turns += ring.X(at) != ring.X(at - 1) || ring.Y(at) != ring.Y(at - 1);
    }
    shape.Part(turns < kFewestTurns ? Vertices{{}, sizeof(double), 0} : ring);
  }

  void End() noexcept { shape.End(); }

  PlaneShape& shape;
};

}  // namespace irs::geo
