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

#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {
namespace {

constexpr uint32_t kLeafEdges = 16;

template<typename Place>
struct Feet {
  double squared;
  Place left;
  Place right;
};

template<typename Place>
Feet<Place> FeetOf(const Place& a, const Place& b, const Place& c,
                   const Place& d) noexcept {
  const auto along = b - a;
  const auto other = d - c;
  const auto between = a - c;
  const auto length = along.Dot(along);
  const auto other_length = other.Dot(other);
  const auto on_other = other.Dot(between);
  double s = 0;
  double t = 0;
  if (length > 0 || other_length > 0) {
    const auto on_along = along.Dot(between);
    if (length == 0) {
      t = std::clamp(on_other / other_length, 0.0, 1.0);
    } else if (other_length == 0) {
      s = std::clamp(-on_along / length, 0.0, 1.0);
    } else {
      const auto both = along.Dot(other);
      const auto turn = length * other_length - both * both;
      if (turn > 0) {
        s = std::clamp((both * on_other - on_along * other_length) / turn, 0.0,
                       1.0);
      }
      t = (both * s + on_other) / other_length;
      if (t < 0) {
        t = 0;
        s = std::clamp(-on_along / length, 0.0, 1.0);
      } else if (t > 1) {
        t = 1;
        s = std::clamp((both - on_along) / length, 0.0, 1.0);
      }
    }
  }
  const auto point_at = [](const Place& from, const Place& to, const Place& way,
                           double part) {
    return part == 0 ? from : part == 1 ? to : from + part * way;
  };
  const auto left = point_at(a, b, along, s);
  const auto right = point_at(c, d, other, t);
  const auto gap = left - right;
  return {gap.Dot(gap), left, right};
}

class Search {
 public:
  Search(const SpaceShape& left, const SpaceShape& right, double enough)
    : _left{left}, _right{right}, _enough{enough * enough} {}

  SpaceNearest Run() {
    Cross(_left, _right, /*swapped=*/false);
    if (!IsDone()) {
      Cross(_right, _left, /*swapped=*/true);
    }
    for (const auto& left : _left.Leaves()) {
      for (const auto& right : _right.Leaves()) {
        if (IsDone()) {
          return Found();
        }
        if (left.box.SquaredGap(right.box) < _nearest.squared) {
          Compare(left, right);
        }
      }
    }
    return Found();
  }

 private:
  bool IsDone() const noexcept { return _nearest.squared <= _enough; }

  SpaceNearest Found() const {
    return {std::sqrt(_nearest.squared), _nearest.left, _nearest.right};
  }

  void Use(double squared, const SpacePoint& left, const SpacePoint& right,
           bool swapped) {
    if (squared < _nearest.squared) {
      _nearest = swapped ? Feet<SpacePoint>{squared, right, left}
                         : Feet<SpacePoint>{squared, left, right};
    }
  }

  void Cross(const SpaceShape& faces, const SpaceShape& edges, bool swapped) {
    for (const auto& face : faces.Faces()) {
      for (const auto& leaf : edges.Leaves()) {
        if (IsDone()) {
          return;
        }
        if (face.box.SquaredGap(leaf.box) < _nearest.squared) {
          Cross(faces, face, edges, leaf, swapped);
        }
      }
    }
  }

  void Cross(const SpaceShape& faces, const SpaceShape::Face& face,
             const SpaceShape& edges, const SpaceShape::Leaf& leaf,
             bool swapped) {
    const auto squared_normal = face.normal.Dot(face.normal);
    std::array<double, kLeafEdges + 1> heights;
    const auto vertices = leaf.edges + (leaf.connected ? 1 : 0);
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
        Use(squared, foot, point, swapped);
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
        Use(0, crossing, crossing, swapped);
      }
    }
  }

  void Compare(const SpaceShape::Leaf& left, const SpaceShape::Leaf& right) {
    const auto left_next = left.connected ? 1U : 0U;
    const auto right_next = right.connected ? 1U : 0U;
    for (uint32_t i = 0; i != left.edges; ++i) {
      const auto a = _left.At(left.first + i);
      const auto b = _left.At(left.first + i + left_next);
      for (uint32_t j = 0; j != right.edges; ++j) {
        const auto feet = FeetOf(a, b, _right.At(right.first + j),
                                 _right.At(right.first + j + right_next));
        Use(feet.squared, feet.left, feet.right, /*swapped=*/false);
      }
    }
  }

  const SpaceShape& _left;
  const SpaceShape& _right;
  double _enough;
  Feet<SpacePoint> _nearest{std::numeric_limits<double>::infinity(), {}, {}};
};

}  // namespace

void SpaceShape::Read(const GeometryRow& row, SpaceAxes axes) {
  _axes = axes;
  _xs.clear();
  _ys.clear();
  _zs.clear();
  _ms.clear();
  _leaves.clear();
  _rings.clear();
  _faces.clear();
  row.Read(*this);
}

void SpaceShape::Begin(duckdb::GeometryShape shape, uint32_t parts) {
  _type = shape.type;
  if (_type == duckdb::GeometryType::POLYGON) {
    _rings_left = parts;
    _first_ring = static_cast<uint32_t>(_rings.size());
  }
}

void SpaceShape::Part(const Vertices& vertices) {
  using enum duckdb::GeometryType;
  const auto first = static_cast<uint32_t>(_xs.size());
  const size_t height = _axes == SpaceAxes::M ? 3 : 2;
  const auto at_axis = [&](size_t axis, duckdb::idx_t at) {
    return vertices.Has(axis) ? vertices.At(axis, at) : 0;
  };
  for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
    if (!vertices.IsEmpty(at)) {
      _xs.push_back(vertices.X(at));
      _ys.push_back(vertices.Y(at));
      _zs.push_back(at_axis(height, at));
      if (_axes == SpaceAxes::ZAndM) {
        _ms.push_back(at_axis(3, at));
      }
    }
  }
  const auto size = static_cast<uint32_t>(_xs.size()) - first;
  const bool is_ring = _type == POLYGON;
  if (size != 0) {
    AddLeaves(first, size, _type != POINT && _type != MULTIPOINT);
    if (is_ring) {
      _rings.push_back({first, size});
    }
  }
  if (is_ring && --_rings_left == 0) {
    AddFace(_first_ring);
  }
}

void SpaceShape::AddLeaves(uint32_t first, uint32_t size, bool connected) {
  const auto edges = connected && size > 1 ? size - 1 : size;
  const auto next = connected && size > 1 ? 1U : 0U;
  for (uint32_t edge = 0; edge < edges; edge += kLeafEdges) {
    Leaf leaf{.box = SpaceBox::Nothing(),
              .first = first + edge,
              .edges = std::min(kLeafEdges, edges - edge),
              .connected = next != 0};
    for (uint32_t at = 0; at != leaf.edges + next; ++at) {
      leaf.box.Add(At(leaf.first + at));
    }
    _leaves.push_back(leaf);
  }
}

void SpaceShape::AddFace(uint32_t first_ring) {
  if (first_ring == _rings.size()) {
    return;
  }
  const auto& shell = _rings[first_ring];
  Face face{.box = SpaceBox::Nothing(),
            .origin = At(shell.first),
            .normal = {},
            .first_ring = first_ring,
            .rings = static_cast<uint32_t>(_rings.size()) - first_ring};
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
       std::span{_rings}.subspan(face.first_ring, face.rings)) {
    const auto place =
      Cross({us + ring.first, vs + ring.first, us + ring.first + 1,
             vs + ring.first + 1, ring.size - 1},
            at);
    if (place.on_edge) {
      return true;
    }
    odd ^= place.odd;
  }
  return odd;
}

SpaceNearest SpaceDistance::Between(const SpaceShape& left,
                                    const SpaceShape& right, double enough) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return {};
  }
  return Search{left, right, enough}.Run();
}

double SpaceDistance::BetweenTimed(const SpaceShape& left,
                                   const SpaceShape& right) {
  auto nearest = std::numeric_limits<double>::infinity();
  for (const auto& own : left.Leaves()) {
    const auto own_next = own.connected ? 1U : 0U;
    for (const auto& other : right.Leaves()) {
      const auto other_next = other.connected ? 1U : 0U;
      if (own.box.SquaredGap(other.box) >= nearest) {
        continue;
      }
      for (uint32_t i = own.first; i != own.first + own.edges; ++i) {
        const auto a = left.TimedAt(i);
        const auto b = left.TimedAt(i + own_next);
        for (uint32_t j = other.first; j != other.first + other.edges; ++j) {
          nearest = std::min(nearest, FeetOf(a, b, right.TimedAt(j),
                                             right.TimedAt(j + other_next))
                                        .squared);
        }
      }
    }
  }
  return std::sqrt(nearest);
}

SpaceNearest SpaceDistance::Farthest(const SpaceShape& left,
                                     const SpaceShape& right) {
  SpaceNearest farthest;
  auto most = -1.0;
  for (const auto& left_leaf : left.Leaves()) {
    const auto left_end =
      left_leaf.first + left_leaf.edges + (left_leaf.connected ? 1 : 0);
    for (const auto& right_leaf : right.Leaves()) {
      if (left_leaf.box.SquaredReach(right_leaf.box) <= most) {
        continue;
      }
      const auto right_end =
        right_leaf.first + right_leaf.edges + (right_leaf.connected ? 1 : 0);
      for (auto i = left_leaf.first; i != left_end; ++i) {
        const auto a = left.At(i);
        for (auto j = right_leaf.first; j != right_end; ++j) {
          const auto b = right.At(j);
          const auto gap = a - b;
          if (const auto squared = gap.Dot(gap); squared > most) {
            most = squared;
            farthest = {std::sqrt(squared), a, b};
          }
        }
      }
    }
  }
  return farthest;
}

}  // namespace irs::geo
