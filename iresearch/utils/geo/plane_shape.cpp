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

#include "iresearch/utils/geo/plane_shape.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <span>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/geo/orientation.hpp"

#pragma clang fp contract(off)

namespace irs::geo {
namespace {

Crossings CrossExactly(const Edges& edges, const Point& point) noexcept {
  bool odd = false;
  for (uint32_t edge = 0; edge != edges.count; ++edge) {
    const auto from = edges.From(edge);
    const auto to = edges.To(edge);
    const auto [low, high] = std::minmax(from.y, to.y);
    if (point.y < low || point.y > high) {
      continue;
    }
    const auto side = Side(from, to, point);
    if (side == 0 && Box::Of(from, to).Covers(point)) {
      return {.odd = false, .on_edge = true};
    }
    const bool straddles = (from.y > point.y) != (to.y > point.y);
    odd ^= straddles && (side > 0) == (to.y > from.y);
  }
  return {.odd = odd, .on_edge = false};
}

struct BoundaryCount {
  void Add(uint32_t polygonal) noexcept {
    count += count == 0 || last != polygonal;
    last = polygonal;
  }

  uint32_t count = 0;
  uint32_t last = 0;
};

}  // namespace

Crossings Cross(const Edges& edges, const Point& point) noexcept {
  const auto* __restrict x0 = edges.x0;
  const auto* __restrict y0 = edges.y0;
  const auto* __restrict x1 = edges.x1;
  const auto* __restrict y1 = edges.y1;
  const auto [x, y] = point;
  uint64_t crossings = 0;
  uint64_t doubtful = 0;
  for (uint32_t edge = 0; edge != edges.count; ++edge) {
    const auto from_y = y0[edge] - y;
    const auto to_y = y1[edge] - y;
    const auto left = (x0[edge] - x) * to_y;
    const auto right = from_y * (x1[edge] - x);
    const auto area = left - right;
    const auto error = kSideError * (std::abs(left) + std::abs(right));
    const uint64_t straddles = (from_y > 0) != (to_y > 0);
    const uint64_t reaches =
      !((from_y > 0) & (to_y > 0)) & !((from_y < 0) & (to_y < 0));
    const uint64_t ahead = (area > 0) == (to_y > from_y);
    crossings += straddles & ahead;
    doubtful |= reaches & (std::abs(area) <= error);
  }
  return doubtful != 0 ? CrossExactly(edges, point)
                       : Crossings{.odd = crossings % 2 != 0, .on_edge = false};
}

Stripes::Stripes(std::span<const Run> runs, const double* xs, const double* ys,
                 const Box& bounds)
  : _low{bounds.low.y} {
  uint64_t edges = 0;
  double climbs = 0;
  ForEachPolygon(runs, [&](std::span<const Run> rings) {
    for (const auto& ring : rings) {
      edges += ring.size - 1;
      for (uint32_t at = 1; at != ring.size; ++at) {
        climbs += std::abs(ys[ring.first + at] - ys[ring.first + at - 1]);
      }
    }
    return true;
  });
  const auto height = bounds.high.y - bounds.low.y;
  const auto wanted = std::min(
    static_cast<double>(edges) / 4,
    4 * static_cast<double>(edges) * (climbs > 0 ? height / climbs : 0));
  const auto count = wanted > 1 ? static_cast<uint32_t>(wanted) : 1;
  _last = count - 1;
  _per_unit = height > 0 ? count / height : 0;

  _stripes.assign(count + 1, 0);
  std::vector<uint32_t> sizes(count, 0);
  std::vector<uint32_t> groups(count, 0);
  const auto for_each_edge = [&](std::span<const Run> rings, auto&& on_edge) {
    for (const auto& ring : rings) {
      for (auto at = ring.first; at != ring.first + ring.size - 1; ++at) {
        const auto [low, high] = std::minmax(ys[at], ys[at + 1]);
        const auto last = StripeOf(high);
        for (auto stripe = StripeOf(low); stripe <= last; ++stripe) {
          on_edge(stripe, at);
        }
      }
    }
  };
  std::vector<uint32_t> polygon_of(count, 0);
  uint32_t polygon = 0;
  ForEachPolygon(runs, [&](std::span<const Run> rings) {
    ++polygon;
    for_each_edge(rings, [&](uint32_t stripe, uint32_t) {
      ++sizes[stripe];
      if (polygon_of[stripe] != polygon) {
        polygon_of[stripe] = polygon;
        ++groups[stripe];
      }
    });
    return true;
  });

  std::vector<uint32_t> next(count);
  uint32_t group = 0;
  _capacity = 0;
  for (uint32_t stripe = 0; stripe != count; ++stripe) {
    _stripes[stripe] = group;
    next[stripe] = _capacity;
    group += groups[stripe];
    _capacity += sizes[stripe];
  }
  _stripes[count] = group;
  _groups.resize(group);
  _edges.resize(size_t{4} * _capacity);
  std::vector<uint32_t> open{_stripes.begin(), _stripes.end() - 1};
  absl::c_fill(polygon_of, 0);
  polygon = 0;
  ForEachPolygon(runs, [&](std::span<const Run> rings) {
    ++polygon;
    for_each_edge(rings, [&](uint32_t stripe, uint32_t at) {
      const auto to = next[stripe]++;
      if (polygon_of[stripe] != polygon) {
        polygon_of[stripe] = polygon;
        _groups[open[stripe]++] = {
          .first = to, .edges = 0, .polygonal = rings[0].polygonal};
      }
      ++_groups[open[stripe] - 1].edges;
      auto* edge = _edges.data() + to;
      edge[0] = xs[at];
      edge[_capacity] = ys[at];
      edge[size_t{2} * _capacity] = xs[at + 1];
      edge[size_t{3} * _capacity] = ys[at + 1];
    });
    return true;
  });
}

InAreas Stripes::Locate(const Point& point,
                        std::optional<uint32_t> skipped) const noexcept {
  const auto stripe = StripeOf(point.y);
  BoundaryCount boundaries;
  for (auto at = _stripes[stripe]; at != _stripes[stripe + 1]; ++at) {
    const auto& group = _groups[at];
    if (group.polygonal == skipped) {
      continue;
    }
    const auto* first = _edges.data() + group.first;
    const auto crossings = Cross({.x0 = first,
                                  .y0 = first + _capacity,
                                  .x1 = first + size_t{2} * _capacity,
                                  .y1 = first + size_t{3} * _capacity,
                                  .count = group.edges},
                                 point);
    if (crossings.on_edge) {
      boundaries.Add(group.polygonal);
    } else if (crossings.odd) {
      return {.inside = true};
    }
  }
  return {.boundaries = boundaries.count};
}

void PlaneShape::Read(const GeometryRow& row) {
  Clear();
  row.Read(*this);
}

void PlaneShape::Clear() {
  _runs.clear();
  _xs.clear();
  _ys.clear();
  _zs.clear();
  _bounds = Box::Nothing();
  _turns.clear();
  _locator.Clear();
  _elements = 0;
  _polygonals = 0;
  _polygons_left = 0;
  _has_tree = false;
  _has_areas = false;
  _has_lines = false;
  _has_points = false;
  _has_nan = false;
  _has_z = false;
}

void PlaneShape::Begin(duckdb::GeometryShape shape, uint32_t parts) {
  using enum duckdb::GeometryType;
  if (_keeps_z && !_has_z && duckdb::HasZ(shape.vertex)) {
    _has_z = true;
    _zs.assign(_xs.size(), std::numeric_limits<double>::quiet_NaN());
  }
  switch (shape.type) {
    case LINESTRING:
    case MULTILINESTRING:
      _role = Role::Line;
      break;
    case POLYGON:
      _role = Role::Shell;
      _skipped = false;
      if (_polygons_left != 0) {
        --_polygons_left;
      } else {
        ++_polygonals;
      }
      break;
    case MULTIPOLYGON:
      _polygons_left = parts;
      _polygonals += parts != 0;
      break;
    default:
      _role = Role::Point;
  }
}

void PlaneShape::DropRepeated(uint32_t first) {
  const auto* __restrict xs = _xs.data() + first;
  const auto* __restrict ys = _ys.data() + first;
  const auto count = VertexCount() - first;
  uint64_t repeated = 0;
  for (uint32_t at = 1; at < count; ++at) {
    repeated |= (xs[at] == xs[at - 1]) & (ys[at] == ys[at - 1]);
  }
  if (repeated == 0) {
    return;
  }
  auto kept = first;
  for (auto at = first + 1; at != first + count; ++at) {
    if (At(at) != At(kept)) {
      ++kept;
      _xs[kept] = _xs[at];
      _ys[kept] = _ys[at];
      if (_has_z) {
        _zs[kept] = _zs[at];
      }
    }
  }
  _xs.resize(size_t{kept} + 1);
  _ys.resize(size_t{kept} + 1);
  if (_has_z) {
    _zs.resize(size_t{kept} + 1);
  }
}

void PlaneShape::Part(const Vertices& vertices) {
  const auto first = VertexCount();
  const auto role = _role;
  if (role == Role::Shell) {
    _role = Role::Hole;
    _skipped = vertices.size() == 0;
  }
  if (vertices.size() == 0 || (role == Role::Hole && _skipped)) {
    return;
  }
  const auto count = static_cast<uint32_t>(vertices.size());
  const auto room = size_t{first} + count + 1;
  if (room > _xs.capacity()) {
    containers::ReserveMore(_xs, size_t{count} + 1);
    containers::ReserveMore(_ys, size_t{count} + 1);
  }
  const auto z_at = [&](uint32_t vertex) {
    return vertices.Has(2) ? vertices.At(2, vertex)
                           : std::numeric_limits<double>::quiet_NaN();
  };
  if (role == Role::Point) {
    for (uint32_t at = 0; at != count; ++at) {
      if (!vertices.IsEmpty(at)) {
        _xs.push_back(vertices.X(at));
        _ys.push_back(vertices.Y(at));
        if (_has_z) {
          _zs.push_back(z_at(at));
        }
      }
    }
  } else {
    if (_has_z) {
      for (uint32_t at = 0; at != count; ++at) {
        _zs.push_back(z_at(at));
      }
    }
    _xs.resize(size_t{first} + count);
    _ys.resize(size_t{first} + count);
    if (vertices.Stride() == sizeof(double)) {
      std::memcpy(_xs.data() + first, vertices.Column(0),
                  count * sizeof(double));
      std::memcpy(_ys.data() + first, vertices.Column(1),
                  count * sizeof(double));
    } else {
      for (uint32_t at = 0; at != count; ++at) {
        _xs[first + at] = vertices.X(at);
        _ys[first + at] = vertices.Y(at);
      }
    }
    DropRepeated(first);
    const auto last = VertexCount() - 1;
    if (last == first || (role != Role::Line && At(first) != At(last))) {
      _xs.push_back(_xs[first]);
      _ys.push_back(_ys[first]);
      if (_has_z) {
        _zs.push_back(_zs[first]);
      }
    }
  }
  const auto size = VertexCount() - first;
  if (size == 0) {
    return;
  }
  const auto bounds = [&](ScratchVector<double>& column) {
    constexpr auto kInfinity = std::numeric_limits<double>::infinity();
    const auto numbers = std::span{column}.subspan(first);
    const auto found =
      codecs::numeric::FloatBoundsOf<double>(numbers.data(), size);
    if (role == Role::Point ||
        (found.hi != kInfinity && found.lo != -kInfinity)) [[likely]] {
      return found;
    }
    absl::c_replace_if(
      numbers, [](double number) { return std::isinf(number); },
      std::numeric_limits<double>::quiet_NaN());
    return codecs::numeric::FloatBoundsOf<double>(numbers.data(), size);
  };
  const auto xs = bounds(_xs);
  const auto ys = bounds(_ys);
  const Box box{{xs.lo, ys.lo}, {xs.hi, ys.hi}};
  _has_nan |= xs.nan || ys.nan;
  _bounds.Add(box);
  _has_areas |= role == Role::Shell;
  _has_lines |= role == Role::Line;
  _has_points |= role == Role::Point;
  _elements += role != Role::Hole;
  _runs.push_back({.box = box,
                   .first = first,
                   .size = size,
                   .element = _elements,
                   .polygonal = _polygonals,
                   .role = role});
}

const EdgeTree& PlaneShape::Tree() const {
  if (!_has_tree) {
    _tree.Clear();
    for (uint32_t at = 0; at != _runs.size(); ++at) {
      const auto& run = _runs[at];
      _tree.Add(at, run.first, run.size, run.role != Role::Point, Xs(), Ys());
    }
    _tree.Finish();
    _has_tree = true;
  }
  return _tree;
}

void PlaneShape::PrepareToShare() const {
  Tree();
  if (_has_areas) {
    _locator.Prepare(_runs, Xs(), Ys(), _bounds);
  }
  for (uint32_t run = 0; run != _runs.size(); ++run) {
    if (_runs[run].IsRing()) {
      IsCounterClockwise(run);
    }
  }
}

double PlaneShape::Area() const noexcept {
  double area = 0;
  for (const auto& run : _runs) {
    if (run.IsRing()) {
      const auto ring =
        RingArea({{duckdb::const_data_ptr_cast(_xs.data() + run.first),
                   duckdb::const_data_ptr_cast(_ys.data() + run.first), nullptr,
                   nullptr},
                  sizeof(double),
                  run.size});
      area += run.role == Role::Hole ? -ring : ring;
    }
  }
  return area;
}

void PlaneShape::CheckFinite(const char* function) const {
  if (!IsFinite()) {
    ThrowNotFinite(function);
  }
}

void ThrowNotFinite(const char* function) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG(function, " takes only shapes with finite coordinates"));
}

void ThrowCrossesItself(const char* function, const Point& near) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG(function, ": the boundary of a shape crosses itself near (", near.x,
            " ", near.y, ")"),
    ERR_HINT("Such a shape is not valid. ST_MakeValid repairs it."));
}

bool PlaneShape::IsCounterClockwise(uint32_t run) const {
  if (_turns.empty()) {
    _turns.assign(_runs.size(), Turn::Unknown);
  }
  auto& turn = _turns[run];
  if (turn == Turn::Unknown) {
    const auto& ring = _runs[run];
    turn =
      geo::IsCounterClockwise(
        ring.size, [&](uint32_t vertex) { return At(ring.first + vertex); })
        ? Turn::CounterClockwise
        : Turn::Clockwise;
  }
  return turn == Turn::CounterClockwise;
}

namespace {

bool HasManyVertices(std::span<const Run> rings) noexcept {
  constexpr uint32_t kFew = 32;
  return rings.back().first + rings.back().size - rings.front().first > kFew;
}

}  // namespace

void AreaLocator::Prepare(std::span<const Run> rings, const double* xs,
                          const double* ys, const Box& bounds) {
  if (!_stripes && !rings.empty() && HasManyVertices(rings)) {
    _stripes.emplace(rings, xs, ys, bounds);
  }
}

InAreas AreaLocator::Locate(std::span<const Run> rings, const double* xs,
                            const double* ys, const Box& bounds,
                            const Point& point,
                            std::optional<uint32_t> skipped) {
  if (rings.empty() || !bounds.Covers(point)) {
    return {};
  }
  if (!_stripes && HasManyVertices(rings)) {
    constexpr uint32_t kLocatedDirectly = 4;
    if (++_located > kLocatedDirectly) {
      Prepare(rings, xs, ys, bounds);
    }
  }
  if (_stripes) {
    return _stripes->Locate(point, skipped);
  }
  BoundaryCount boundaries;
  bool found = false;
  ForEachPolygon(rings, [&](std::span<const Run> polygon) {
    if (polygon[0].polygonal == skipped) {
      return true;
    }
    bool inside = false;
    for (const auto& ring : polygon) {
      const auto crossings = Cross({.x0 = xs + ring.first,
                                    .y0 = ys + ring.first,
                                    .x1 = xs + ring.first + 1,
                                    .y1 = ys + ring.first + 1,
                                    .count = ring.size - 1},
                                   point);
      if (crossings.on_edge) {
        boundaries.Add(ring.polygonal);
        return true;
      }
      inside ^= crossings.odd;
    }
    found = inside;
    return !inside;
  });
  return {.inside = found, .boundaries = boundaries.count};
}

}  // namespace irs::geo
