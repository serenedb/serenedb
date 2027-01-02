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

#include "iresearch/utils/geo/space_distance.hpp"

#include <array>
#include <cmath>
#include <tuple>

#include "iresearch/utils/geo/hilbert_order.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {
namespace {

using Leaf = EdgeTreeParts::Leaf;

constexpr double kInfinity = std::numeric_limits<double>::infinity();

uint32_t EndOf(const Leaf& leaf) noexcept {
  return leaf.first + leaf.edges + (leaf.connected ? 1 : 0);
}

template<typename Place>
struct Feet {
  double squared;
  Place left;
  Place right;
};

template<typename Place>
Feet<Place> FootOn(const Place& point, const Place& from,
                   const Place& to) noexcept {
  const auto way = to - from;
  const auto length = way.Dot(way);
  const auto along = (point - from).Dot(way);
  const auto foot = !(along > 0)      ? from
                    : along >= length ? to
                                      : from + (along / length) * way;
  const auto gap = point - foot;
  return {gap.Dot(gap), point, foot};
}

template<typename Place>
std::optional<Feet<Place>> FeetWithin(const Place& a, const Place& b,
                                      const Place& c, const Place& d) noexcept {
  const auto along = b - a;
  const auto other = d - c;
  const auto between = a - c;
  const auto length = along.Dot(along);
  const auto other_length = other.Dot(other);
  const auto both = along.Dot(other);
  const auto on_along = along.Dot(between);
  const auto on_other = other.Dot(between);
  const auto turn = length * other_length - both * both;
  const auto s = (both * on_other - on_along * other_length) / turn;
  const auto t = (both * s + on_other) / other_length;
  if (!(turn > 0 && s > 0 && s < 1 && t > 0 && t < 1)) {
    return std::nullopt;
  }
  const auto left = a + s * along;
  const auto right = c + t * other;
  const auto gap = left - right;
  return Feet<Place>{gap.Dot(gap), left, right};
}

template<typename Place>
class Closest {
 public:
  Closest(const SpaceShape& left, const SpaceShape& right,
          double enough) noexcept
    : _left{left}, _right{right}, _enough{SquareWithin(enough)} {}

  static double Bound(const SpaceBox& left, const SpaceBox& right) noexcept {
    return left.SquaredDistance(right);
  }

  double Limit() const noexcept { return _nearest.squared; }

  static bool MayCross() noexcept { return false; }

  bool IsDone() const noexcept { return _nearest.squared <= _enough; }

  bool Look(const Leaf& left, const Leaf& right, bool) noexcept {
    LookFromCorners(_left, left, _right, right, /*swapped=*/false);
    LookFromCorners(_right, right, _left, left, /*swapped=*/true);
    if (left.connected && right.connected) {
      for (auto i = left.first; i != left.first + left.edges; ++i) {
        const auto a = PlaceAt(_left, i);
        const auto b = PlaceAt(_left, i + 1);
        for (auto j = right.first; j != right.first + right.edges; ++j) {
          if (const auto feet = FeetWithin(a, b, PlaceAt(_right, j),
                                           PlaceAt(_right, j + 1))) {
            Use(*feet, /*swapped=*/false);
          }
        }
      }
    }
    return IsDone();
  }

  void LookThrough(const SpaceShape& faces, const SpaceShape& edges,
                   std::vector<EdgeTreeParts::Node>& open, bool swapped) {
    for (const auto& face : faces.Faces()) {
      edges.Tree().ForEachLeaf(
        open,
        [&](const SpaceBox& box) {
          return !IsDone() &&
                 face.box.SquaredDistance(box) < _nearest.squared;
        },
        [&](const Leaf& leaf) { Cross(faces, face, edges, leaf, swapped); });
    }
  }

  const Feet<Place>& Found() const noexcept { return _nearest; }

 private:
  static Place PlaceAt(const SpaceShape& shape, uint32_t vertex) noexcept {
    if constexpr (std::is_same_v<Place, TimedPoint>) {
      return shape.TimedAt(vertex);
    } else {
      return shape.At(vertex);
    }
  }

  void Use(const Feet<Place>& feet, bool swapped) noexcept {
    if (feet.squared < _nearest.squared) {
      _nearest =
        swapped ? Feet<Place>{feet.squared, feet.right, feet.left} : feet;
    }
  }

  void LookFromCorners(const SpaceShape& vertices, const Leaf& vertex_leaf,
                       const SpaceShape& edges, const Leaf& edge_leaf,
                       bool swapped) noexcept {
    const auto next = edge_leaf.connected ? 1U : 0U;
    for (auto at = vertex_leaf.first; at != EndOf(vertex_leaf); ++at) {
      const auto point = PlaceAt(vertices, at);
      for (auto edge = edge_leaf.first; edge != edge_leaf.first + edge_leaf.edges;
           ++edge) {
        Use(
          FootOn(point, PlaceAt(edges, edge), PlaceAt(edges, edge + next)),
          swapped);
      }
    }
  }

  void Cross(const SpaceShape& faces, const SpaceShape::Face& face,
             const SpaceShape& edges, const Leaf& leaf, bool swapped) {
    const auto squared_normal = face.normal.Dot(face.normal);
    std::array<double, EdgeTreeParts::kFanout + 1> heights;
    const auto vertices = EndOf(leaf) - leaf.first;
    for (uint32_t at = 0; at != vertices; ++at) {
      const auto point = edges.At(leaf.first + at);
      const auto height = face.normal.Dot(point - face.origin);
      heights[at] = height;
      const auto squared = height * height / squared_normal;
      if (!(squared < _nearest.squared)) {
        continue;
      }
      const auto foot =
        height == 0 ? point : point - (height / squared_normal) * face.normal;
      if (faces.IsOver(face, foot)) {
        Use({squared, foot, point}, swapped);
      }
    }
    for (uint32_t at = 0; leaf.connected && at != leaf.edges; ++at) {
      if (!((heights[at] < 0 && heights[at + 1] > 0) ||
            (heights[at] > 0 && heights[at + 1] < 0))) {
        continue;
      }
      const auto from = edges.At(leaf.first + at);
      const auto part = heights[at] / (heights[at] - heights[at + 1]);
      const auto crossing =
        from + part * (edges.At(leaf.first + at + 1) - from);
      if (faces.IsOver(face, crossing)) {
        Use({0, crossing, crossing}, swapped);
      }
    }
  }

  const SpaceShape& _left;
  const SpaceShape& _right;
  double _enough;
  Feet<Place> _nearest{kInfinity, {}, {}};
};

class MostApart {
 public:
  MostApart(const SpaceShape& left, const SpaceShape& right) noexcept
    : _left{left}, _right{right} {}

  static double Bound(const SpaceBox& left, const SpaceBox& right) noexcept {
    return -left.SquaredReach(right);
  }

  double Limit() const noexcept { return std::nextafter(-_squared, kInfinity); }

  static bool MayCross() noexcept { return false; }

  bool Look(const Leaf& left, const Leaf& right, bool) noexcept {
    for (auto i = left.first; i != EndOf(left); ++i) {
      const auto from = _left.At(i);
      for (auto j = right.first; j != EndOf(right); ++j) {
        const auto gap = from - _right.At(j);
        const auto squared = gap.Dot(gap);
        if (squared > _squared ||
            (squared == _squared && std::tie(i, j) < std::tie(_from, _to))) {
          _squared = squared;
          _from = i;
          _to = j;
        }
      }
    }
    return false;
  }

  SpaceNearest Found() const noexcept {
    if (_squared < 0) {
      return {};
    }
    return {std::sqrt(_squared), _left.At(_from), _right.At(_to)};
  }

 private:
  const SpaceShape& _left;
  const SpaceShape& _right;
  double _squared = -1;
  uint32_t _from = 0;
  uint32_t _to = 0;
};

}  // namespace

void SpaceShape::Read(const GeometryRow& row, SpaceAxes axes) {
  _axes = axes;
  _xs.clear();
  _ys.clear();
  _zs.clear();
  _ms.clear();
  _runs.clear();
  _faces.clear();
  _has_tree = false;
  row.Read(*this);
}

void SpaceShape::Begin(duckdb::GeometryShape shape, uint32_t parts) {
  using enum duckdb::GeometryType;
  switch (shape.type) {
    case LINESTRING:
    case MULTILINESTRING:
      _role = Role::Line;
      return;
    case POLYGON:
      _role = Role::Shell;
      _rings_left = parts;
      _first_ring = static_cast<uint32_t>(_runs.size());
      return;
    default:
      _role = Role::Point;
  }
}

void SpaceShape::Part(const Vertices& vertices) {
  const auto role = _role;
  const size_t height = _axes == SpaceAxes::M ? 3 : 2;
  const auto at_axis = [&](size_t axis, duckdb::idx_t at) {
    return vertices.Has(axis) ? vertices.At(axis, at) : 0;
  };
  auto first = VertexCount();
  const auto finish = [&] {
    if (VertexCount() != first) {
      AddRun(role, first);
      first = VertexCount();
    }
  };
  for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
    const auto x = vertices.X(at);
    const auto y = vertices.Y(at);
    const auto z = at_axis(height, at);
    const auto m = _axes == SpaceAxes::ZAndM ? at_axis(3, at) : 0;
    if (!std::isfinite(x + y + z + m)) [[unlikely]] {
      if (role == Role::Line) {
        finish();
      }
      continue;
    }
    _xs.push_back(x);
    _ys.push_back(y);
    _zs.push_back(z);
    _ms.push_back(m);
  }
  finish();
  if (role == Role::Shell && --_rings_left == 0) {
    AddFace();
  }
}

void SpaceShape::AddRun(Role role, uint32_t first) {
  const auto last = VertexCount() - 1;
  const auto is_open = [&] {
    return _xs[first] != _xs[last] || _ys[first] != _ys[last] ||
           _zs[first] != _zs[last] || _ms[first] != _ms[last];
  };
  if (role != Role::Point &&
      (last == first || (role == Role::Shell && is_open()))) {
    for (auto* const column : {&_xs, &_ys, &_zs, &_ms}) {
      column->push_back((*column)[first]);
    }
  }
  _runs.push_back(
    {.first = first, .size = VertexCount() - first, .role = role});
}

void SpaceShape::AddFace() {
  if (_first_ring == _runs.size()) {
    return;
  }
  const auto& shell = _runs[_first_ring];
  Face face{.box = SpaceBox::Nothing(),
            .origin = At(shell.first),
            .normal = {},
            .first_run = _first_ring,
            .rings = static_cast<uint32_t>(_runs.size()) - _first_ring};
  for (uint32_t at = 0; at != shell.size; ++at) {
    const auto point = At(shell.first + at);
    face.box.Add(point);
    if (at + 1 != shell.size) {
      face.normal =
        face.normal +
        (point - face.origin).Cross(At(shell.first + at + 1) - face.origin);
    }
  }
  if (face.normal.Dot(face.normal) > 0) {
    _faces.push_back(face);
  }
}

bool SpaceShape::IsOver(const Face& face,
                        const SpacePoint& point) const noexcept {
  const auto x = std::abs(face.normal.x);
  const auto y = std::abs(face.normal.y);
  const auto z = std::abs(face.normal.z);
  const bool drops_x = x > y && x > z;
  const bool drops_y = !drops_x && y > z;
  const auto* us = drops_x ? _ys.data() : _xs.data();
  const auto* vs = drops_x || drops_y ? _zs.data() : _ys.data();
  const Point at{drops_x ? point.y : point.x,
                 drops_x || drops_y ? point.z : point.y};
  bool odd = false;
  for (const auto& ring :
       std::span{_runs}.subspan(face.first_run, face.rings)) {
    const auto place =
      CrossPath({us + ring.first, vs + ring.first, ring.size}, at);
    if (place.on_edge) {
      return true;
    }
    odd ^= place.odd;
  }
  return odd;
}

const SpaceShape::EdgesInSpace& SpaceShape::Tree() const {
  if (!_has_tree) {
    _tree.Clear();
    for (uint32_t at = 0; at != _runs.size(); ++at) {
      const auto& run = _runs[at];
      _tree.AddRun(at, run.first, run.size, run.role != Role::Point,
                   [&](uint32_t begin, uint32_t end) {
                     auto box = SpaceBox::Nothing();
                     for (auto vertex = begin; vertex != end; ++vertex) {
                       box.Add(At(vertex));
                     }
                     return box;
                   });
    }
    _tree.FinishBy([](std::span<const SpaceBox> boxes) {
      return OrderAlongHilbertCurve(boxes);
    });
    _has_tree = true;
  }
  return _tree;
}

SpaceNearest SpaceDistance::Between(const SpaceShape& left,
                                    const SpaceShape& right, double enough) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return {};
  }
  Closest<SpacePoint> closest{left, right, enough};
  closest.LookThrough(left, right, _open, /*swapped=*/false);
  closest.LookThrough(right, left, _open, /*swapped=*/true);
  if (!closest.IsDone()) {
    VisitLeafPairs(left, right, _pairs, closest);
  }
  const auto& [squared, own, other] = closest.Found();
  return {std::sqrt(squared), own, other};
}

double SpaceDistance::BetweenTimed(const SpaceShape& left,
                                   const SpaceShape& right) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return kInfinity;
  }
  Closest<TimedPoint> closest{left, right, /*enough=*/0};
  VisitLeafPairs(left, right, _pairs, closest);
  return std::sqrt(closest.Found().squared);
}

SpaceNearest SpaceDistance::Farthest(const SpaceShape& left,
                                     const SpaceShape& right) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return {};
  }
  MostApart apart{left, right};
  VisitLeafPairs(left, right, _pairs, apart);
  return apart.Found();
}

}  // namespace irs::geo
