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
#include <absl/strings/str_format.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <span>
#include <string_view>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/geo/orientation.hpp"

namespace irs::geo {

void PlaneShape::Read(const GeometryRow& row) {
  Clear();
  row.Read(*this);
}

void PlaneShape::Append(std::span<const PlaneShape* const> parts,
                        Parallel parallel) {
  constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
  struct Start {
    uint32_t vertex;
    uint32_t run;
    uint32_t element;
    uint32_t polygonal;
  };
  std::vector<Start> starts;
  starts.reserve(parts.size());
  Start next{VertexCount(), static_cast<uint32_t>(_runs.size()), _elements,
             _polygonals};
  bool has_z = _has_z;
  for (const auto* part : parts) {
    starts.push_back(next);
    next.vertex += part->VertexCount();
    next.run += static_cast<uint32_t>(part->_runs.size());
    next.element += part->_elements;
    next.polygonal += part->_polygonals;
    _bounds.Add(part->_bounds);
    has_z |= part->_has_z;
    _has_areas |= part->_has_areas;
    _has_lines |= part->_has_lines;
    _has_points |= part->_has_points;
    _has_nan |= part->_has_nan;
  }
  if (has_z && !_has_z) {
    _zs.assign(_xs.size(), kNaN);
    _has_z = true;
  }
  _elements = next.element;
  _polygonals = next.polygonal;
  _xs.resize(next.vertex);
  _ys.resize(next.vertex);
  _zs.resize(_has_z ? next.vertex : 0);
  _runs.resize(next.run);
  parallel(parts.size(), [&](size_t at) {
    const auto& part = *parts[at];
    const auto& start = starts[at];
    absl::c_copy(part._xs, _xs.begin() + start.vertex);
    absl::c_copy(part._ys, _ys.begin() + start.vertex);
    if (part._has_z) {
      absl::c_copy(part._zs, _zs.begin() + start.vertex);
    } else if (_has_z) {
      std::fill_n(_zs.begin() + start.vertex, part.VertexCount(), kNaN);
    }
    absl::c_transform(part._runs, _runs.begin() + start.run, [&](Run run) {
      run.first += start.vertex;
      run.element += start.element;
      run.polygonal += start.polygonal;
      return run;
    });
  });
}

void PlaneShape::Clear() {
  _runs.clear();
  _xs.clear();
  _ys.clear();
  _zs.clear();
  _bounds = Box::Nothing();
  _turns.clear();
  _area.reset();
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

void PlaneShape::Resize(uint32_t vertices) {
  _xs.resize(vertices);
  _ys.resize(vertices);
  if (_has_z) {
    _zs.resize(vertices);
  }
}

void PlaneShape::Scale(double factor) noexcept {
  const auto scale = [&](Box& box) {
    box = {{factor * box.low.x, factor * box.low.y},
           {factor * box.high.x, factor * box.high.y}};
  };
  for (auto* const column : {&_xs, &_ys}) {
    for (auto& number : *column) {
      number *= factor;
    }
  }
  scale(_bounds);
  for (auto& run : _runs) {
    scale(run.box);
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
  Resize(kept + 1);
}

bool PlaneShape::AddRun(Role role, uint32_t first) {
  if (role != Role::Point) {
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
  const auto xs =
    codecs::numeric::FloatBoundsOf<double>(_xs.data() + first, size);
  const auto ys =
    codecs::numeric::FloatBoundsOf<double>(_ys.data() + first, size);
  const Box box{{xs.lo, ys.lo}, {xs.hi, ys.hi}};
  if (xs.nan || ys.nan || (role != Role::Point && !box.IsFinite()))
    [[unlikely]] {
    return false;
  }
  _bounds.Add(box);
  _has_areas |= role == Role::Shell;
  _has_lines |= role == Role::Line;
  _has_points |= role == Role::Point;
  _runs.push_back({.box = box,
                   .first = first,
                   .size = size,
                   .element = _elements,
                   .polygonal = _polygonals,
                   .role = role});
  return true;
}

void PlaneShape::AddKnown(Role role, uint32_t first) {
  _has_nan = true;
  const std::vector<double> xs(_xs.begin() + first, _xs.end());
  const std::vector<double> ys(_ys.begin() + first, _ys.end());
  const std::vector<double> zs(_zs.begin() + (_has_z ? first : 0), _zs.end());
  Resize(first);
  const auto finish = [&] {
    if (VertexCount() != first) {
      AddRun(role, first);
      first = VertexCount();
    }
  };
  for (size_t at = 0; at != xs.size(); ++at) {
    const bool is_known = role == Role::Point
                            ? !std::isnan(xs[at]) && !std::isnan(ys[at])
                            : std::isfinite(xs[at]) && std::isfinite(ys[at]);
    if (is_known) {
      _xs.push_back(xs[at]);
      _ys.push_back(ys[at]);
      if (_has_z) {
        _zs.push_back(zs[at]);
      }
    } else if (role == Role::Line && !_spans_unknown) {
      finish();
    }
  }
  _skipped |= role == Role::Shell && VertexCount() == first;
  finish();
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
  }
  if (VertexCount() == first) {
    return;
  }
  _elements += role != Role::Hole;
  if (!AddRun(role, first)) [[unlikely]] {
    AddKnown(role, first);
  }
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

bool PlaneShape::HoldsPoint(const Point& point) const {
  constexpr uint32_t kFewVertices = 64;
  if (!_has_points || !_bounds.Covers(point)) {
    return false;
  }
  const auto is_among = [&](uint32_t first, uint32_t count) {
    for (auto at = first; at != first + count; ++at) {
      if (At(at) == point) {
        return true;
      }
    }
    return false;
  };
  if (VertexCount() <= kFewVertices) {
    return absl::c_any_of(_runs, [&](const Run& run) {
      return run.role == Role::Point && is_among(run.first, run.size);
    });
  }
  containers::SmallVector<EdgeTree::Node, 64> open;
  return Tree().AnyLeaf(
    open, [&](const Box& box) { return box.Covers(point); },
    [&](const EdgeTree::Leaf& leaf) {
      return !leaf.connected && is_among(leaf.first, leaf.edges);
    });
}

bool PlaneShape::IsOnLine(const Point& point) const {
  containers::SmallVector<EdgeTree::Node, 64> open;
  return _has_lines &&
         Tree().AnyLeaf(
           open, [&](const Box& box) { return box.Covers(point); },
           [&](const EdgeTree::Leaf& leaf) {
             if (_runs[leaf.run].role != Role::Line) {
               return false;
             }
             for (auto at = leaf.first; at != leaf.first + leaf.edges; ++at) {
               const auto from = At(at);
               const auto to = At(at + 1);
               if (Box::Of(from, to).Covers(point) &&
                   Side(from, to, point) == 0) {
                 return true;
               }
             }
             return false;
           });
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

double PlaneShape::AreaOf(std::span<const Run> runs) const noexcept {
  double area = 0;
  for (const auto& run : runs) {
    if (run.IsRing()) {
      const auto ring =
        RingArea({Xs() + run.first, Ys() + run.first, run.size});
      area += run.role == Role::Hole ? -ring : ring;
    }
  }
  return area;
}

double PlaneShape::Area() const {
  if (!_area) {
    _area = AreaOf(_runs);
  }
  return *_area;
}

void PlaneShape::CheckCoordinates(std::string_view function) const {
  if (_has_nan) {
    ThrowUnusable(std::numeric_limits<double>::quiet_NaN(), function);
  }
  if (!IsEmpty()) {
    CheckNumber(_bounds.Magnitude(), function);
  }
}

void ThrowUnusable(double number, std::string_view function) {
  if (!std::isfinite(number)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, " takes only shapes with finite coordinates"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG(function, " takes only numbers up to ",
                          kLargestCoordinate, ", not ", number));
}

void ThrowCrossesItself(std::string_view function, const Point& near) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG(function, ": the boundary of a shape crosses itself near ",
            absl::StrFormat("(%.10g %.10g)", near.x, near.y)),
    ERR_HINT("Such a shape is not valid. ST_MakeValid repairs it."));
}

bool PlaneShape::IsCounterClockwise(uint32_t run) const {
  if (_turns.empty()) {
    _turns.assign(_runs.size(), Turn::Unknown);
  }
  auto& turn = _turns[run];
  if (turn == Turn::Unknown) {
    turn = TurnsCounterClockwise(_runs[run]) ? Turn::CounterClockwise
                                             : Turn::Clockwise;
  }
  return turn == Turn::CounterClockwise;
}

bool PlaneShape::TurnsCounterClockwise(const Run& ring) const noexcept {
  return geo::IsCounterClockwise(
    ring.size, [&](uint32_t vertex) { return At(ring.first + vertex); });
}

}  // namespace irs::geo
