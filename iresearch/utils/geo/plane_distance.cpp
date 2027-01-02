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

#include "iresearch/utils/geo/plane_distance.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <tuple>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::geo {
namespace {

constexpr double kInfinity = std::numeric_limits<double>::infinity();

constexpr double kLeastCoordinate = 1 / kLargestCoordinate;

struct Foot {
  double distance;
  Point at;
};

template<bool AnySize>
Foot FootOf(const Point& point, const Point& from, const Point& to) noexcept {
  const auto foot =
    AnySize ? FootFromNearerEnd(point, from, to) : EdgeFoot{point, from, to};
  if (foot.IsInside() && Side(from, to, point) == 0) {
    return {0, point};
  }
  return {AnySize ? foot.Gap() : std::sqrt(SquaredGap(point, from, to)),
          foot.At()};
}

struct Candidate {
  double measure;
  uint32_t vertex;
  uint32_t edge;
};

Candidate NearestOfAnySize(const PlaneShape& vertices,
                           const EdgeTree::Leaf& vertex_leaf,
                           const PlaneShape& edges,
                           const EdgeTree::Leaf& edge_leaf,
                           double limit) noexcept {
  Candidate nearest{.measure = limit, .vertex = 0, .edge = 0};
  const auto next = edge_leaf.connected ? 1U : 0U;
  const auto end =
    vertex_leaf.first + vertex_leaf.edges + (vertex_leaf.connected ? 1 : 0);
  for (auto vertex = vertex_leaf.first; vertex != end; ++vertex) {
    const auto point = vertices.At(vertex);
    for (uint32_t at = 0; at != edge_leaf.edges; ++at) {
      const auto edge = edge_leaf.first + at;
      const auto gap =
        MeasureOf<true>(point, edges.At(edge), edges.At(edge + next));
      if (gap < nearest.measure) {
        nearest = {.measure = gap, .vertex = vertex, .edge = edge};
      }
    }
  }
  return nearest;
}

Candidate NearestVertex(const PlaneShape& vertices,
                        const EdgeTree::Leaf& vertex_leaf,
                        const PlaneShape& edges,
                        const EdgeTree::Leaf& edge_leaf,
                        double limit) noexcept {
  Candidate nearest{.measure = limit, .vertex = 0, .edge = 0};
  const auto count = edge_leaf.edges;
  const auto next = edge_leaf.connected ? 1U : 0U;
  const auto* __restrict xs = edges.Xs() + edge_leaf.first;
  const auto* __restrict ys = edges.Ys() + edge_leaf.first;
  auto box = Box::Nothing();
  for (uint32_t at = 0; at != count + next; ++at) {
    box.Add(Point{xs[at], ys[at]});
  }
  const auto vertex_count = vertex_leaf.edges + (vertex_leaf.connected ? 1 : 0);
  const auto* __restrict vertex_xs = vertices.Xs() + vertex_leaf.first;
  const auto* __restrict vertex_ys = vertices.Ys() + vertex_leaf.first;
  std::array<double, EdgeTree::kFanout + 1> bounds;
  uint64_t is_near = 0;
  for (uint32_t at = 0; at != vertex_count; ++at) {
    const auto x = vertex_xs[at];
    const auto y = vertex_ys[at];
    const auto dx = std::max(std::max(box.low.x - x, x - box.high.x), 0.0);
    const auto dy = std::max(std::max(box.low.y - y, y - box.high.y), 0.0);
    bounds[at] = dx * dx + dy * dy;
    is_near |= uint64_t{bounds[at] < limit};
  }
  if (is_near == 0) {
    return nearest;
  }
  std::array<double, EdgeTree::kFanout> dxs;
  std::array<double, EdgeTree::kFanout> dys;
  std::array<double, EdgeTree::kFanout> lengths;
  for (uint32_t edge = 0; edge != count; ++edge) {
    dxs[edge] = xs[edge + next] - xs[edge];
    dys[edge] = ys[edge + next] - ys[edge];
    lengths[edge] = dxs[edge] * dxs[edge] + dys[edge] * dys[edge];
  }
  for (uint32_t at = 0; at != vertex_count; ++at) {
    if (!(bounds[at] < nearest.measure)) {
      continue;
    }
    const auto x = vertex_xs[at];
    const auto y = vertex_ys[at];
    std::array<double, EdgeTree::kFanout> squared;
    for (uint32_t edge = 0; edge != count; ++edge) {
      const auto px = x - xs[edge];
      const auto py = y - ys[edge];
      const auto along = px * dxs[edge] + py * dys[edge];
      const auto across = px * dys[edge] - py * dxs[edge];
      const auto qx = px - dxs[edge];
      const auto qy = py - dys[edge];
      const auto to_end = along <= 0 ? px * px + py * py : qx * qx + qy * qy;
      const auto to_line = across * across / lengths[edge];
      squared[edge] = along > 0 && along < lengths[edge] ? to_line : to_end;
    }
    for (uint32_t edge = 0; edge != count; ++edge) {
      if (squared[edge] < nearest.measure) {
        nearest = {.measure = squared[edge],
                   .vertex = vertex_leaf.first + at,
                   .edge = edge_leaf.first + edge};
      }
    }
  }
  return nearest;
}

bool FindCrossing(const PlaneShape& left, const EdgeTree::Leaf& left_leaf,
                  const PlaneShape& right, const EdgeTree::Leaf& right_leaf,
                  Nearest& nearest) noexcept {
  for (uint32_t i = 0; i != left_leaf.edges; ++i) {
    const auto a = left.At(left_leaf.first + i);
    const auto b = left.At(left_leaf.first + i + 1);
    const auto box = Box::Of(a, b);
    for (uint32_t j = 0; j != right_leaf.edges; ++j) {
      const auto c = right.At(right_leaf.first + j);
      const auto d = right.At(right_leaf.first + j + 1);
      if (!box.Meets(Box::Of(c, d))) {
        continue;
      }
      if (Side(a, b, c) * Side(a, b, d) < 0 &&
          Side(c, d, a) * Side(c, d, b) < 0) {
        const auto crossing = CrossingOf(a, b, c, d);
        nearest = {.distance = 0, .left = crossing, .right = crossing};
        return true;
      }
    }
  }
  return false;
}

bool FindInside(const PlaneShape& areas, const PlaneShape& other,
                Nearest& nearest) {
  if (!areas.HasAreas() || !areas.Bounds().Meets(other.Bounds())) {
    return false;
  }
  const auto inside = FindCorner(other, [&](const Point& corner) {
    return areas.Locate(corner) != Location::Exterior;
  });
  if (!inside) {
    return false;
  }
  const auto point = other.At(*inside);
  nearest = {.distance = 0, .left = point, .right = point};
  return true;
}

template<bool AnySize>
double LimitOf(double farthest) noexcept {
  if (!(farthest > 0)) {
    return kInfinity;
  }
  const auto wide = farthest * (1 + 1e-12);
  return AnySize ? wide
                 : std::max(wide * wide, std::numeric_limits<double>::min());
}

template<typename Find>
Nearest FindOfAnySize(const PlaneShape& left, const PlaneShape& right,
                      Find&& find) {
  if (!AreHuge(left, right)) [[likely]] {
    const Nearest found = find.template operator()<false>();
    if (!(found.distance < kLeastCoordinate) || found.left == found.right)
      [[likely]] {
      return found;
    }
  }
  return find.template operator()<true>();
}

template<bool AnySize>
class Closest {
 public:
  Closest(const PlaneShape& left, const PlaneShape& right, double enough,
          double farthest, Nearest& nearest) noexcept
    : _left{left},
      _right{right},
      _nearest{nearest},
      _enough{enough},
      _limit{LimitOf<AnySize>(farthest)} {}

  static double Bound(const Box& left, const Box& right) noexcept {
    return MeasureOf<AnySize>(left.GapsTo(right));
  }

  double Limit() const noexcept { return _limit; }

  bool MayCross() const noexcept {
    return _left.Bounds().Meets(_right.Bounds());
  }

  bool Look(const EdgeTree::Leaf& left, const EdgeTree::Leaf& right,
            bool may_cross) noexcept {
    if (may_cross && left.connected && right.connected &&
        FindCrossing(_left, left, _right, right, _nearest)) {
      return true;
    }
    Use(NearestTo(_left, left, _right, right), right, /*vertex_is_left=*/true);
    if (left.connected) {
      Use(NearestTo(_right, right, _left, left), left,
          /*vertex_is_left=*/false);
    }
    return _nearest.distance <= _enough;
  }

 private:
  Candidate NearestTo(const PlaneShape& vertices,
                      const EdgeTree::Leaf& vertex_leaf,
                      const PlaneShape& edges,
                      const EdgeTree::Leaf& edge_leaf) const noexcept {
    if constexpr (AnySize) {
      return NearestOfAnySize(vertices, vertex_leaf, edges, edge_leaf, _limit);
    } else {
      return NearestVertex(vertices, vertex_leaf, edges, edge_leaf, _limit);
    }
  }

  void Use(const Candidate& candidate, const EdgeTree::Leaf& edges,
           bool vertex_is_left) noexcept {
    if (!(candidate.measure < _limit)) {
      return;
    }
    _limit = candidate.measure;
    const auto& vertices = vertex_is_left ? _left : _right;
    const auto& other = vertex_is_left ? _right : _left;
    const auto point = vertices.At(candidate.vertex);
    const auto foot =
      FootOf<AnySize>(point, other.At(candidate.edge),
                      other.At(candidate.edge + (edges.connected ? 1 : 0)));
    _nearest = {.distance = foot.distance,
                .left = vertex_is_left ? point : foot.at,
                .right = vertex_is_left ? foot.at : point};
    if (foot.distance == 0) {
      _limit = 0;
    }
  }

  const PlaneShape& _left;
  const PlaneShape& _right;
  Nearest& _nearest;
  double _enough;
  double _limit;
};

template<bool AnySize>
class MostApart {
 public:
  MostApart(const PlaneShape& left, const PlaneShape& right) noexcept
    : _left{left}, _right{right} {}

  static double Bound(const Box& left, const Box& right) noexcept {
    return -MeasureOf<AnySize>(left.ReachTo(right));
  }

  double Limit() const noexcept { return std::nextafter(-_measure, kInfinity); }

  static bool MayCross() noexcept { return false; }

  bool Look(const EdgeTree::Leaf& left, const EdgeTree::Leaf& right,
            bool) noexcept {
    const auto end = [](const EdgeTree::Leaf& leaf) {
      return leaf.first + leaf.edges + (leaf.connected ? 1 : 0);
    };
    Look(left.first, end(left), right.first, end(right));
    return false;
  }

  void Look(uint32_t left, uint32_t left_end, uint32_t right,
            uint32_t right_end) noexcept {
    const auto* __restrict xs = _right.Xs();
    const auto* __restrict ys = _right.Ys();
    for (; left != left_end; ++left) {
      const auto [x, y] = _left.At(left);
      const auto measure = [&](uint32_t at) {
        return MeasureOf<AnySize>({x - xs[at], y - ys[at]});
      };
      auto most = -1.0;
      for (auto at = right; at != right_end; ++at) {
        most = std::max(most, measure(at));
      }
      if (most < 0 || most < _measure) {
        continue;
      }
      auto at = right;
      while (at + 1 != right_end && !(measure(at) >= most)) {
        ++at;
      }
      if (most > _measure || std::tie(left, at) < std::tie(_from, _to)) {
        _measure = most;
        _from = left;
        _to = at;
      }
    }
  }

  Nearest Found() const noexcept {
    if (_measure < 0) {
      return {};
    }
    const auto from = _left.At(_from);
    const auto to = _right.At(_to);
    return {.distance = std::hypot(from.x - to.x, from.y - to.y),
            .left = from,
            .right = to};
  }

 private:
  const PlaneShape& _left;
  const PlaneShape& _right;
  double _measure = -1;
  uint32_t _from = 0;
  uint32_t _to = 0;
};

}  // namespace

Nearest PlaneDistance::Between(const PlaneShape& left, const PlaneShape& right,
                               double enough, double farthest) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return {};
  }
  Nearest inside;
  if (FindInside(left, right, inside) || FindInside(right, left, inside)) {
    return inside;
  }
  return FindOfAnySize(left, right, [&]<bool AnySize> {
    Nearest nearest;
    Closest<AnySize> closest{left, right, enough, farthest, nearest};
    VisitLeafPairs(left, right, _pairs, closest);
    return nearest;
  });
}

DistanceToPoint::DistanceToPoint(const Point& point, double enough,
                                 double farthest) noexcept
  : _point{point},
    _enough{enough * enough * (1 - 1e-12)},
    _farthest{LimitOf</*AnySize=*/false>(farthest)},
    _limit{_farthest} {}

void DistanceToPoint::Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
  using enum duckdb::GeometryType;
  EndPolygon();
  switch (shape.type) {
    case LINESTRING:
    case MULTILINESTRING:
      _role = Role::Line;
      return;
    case POLYGON:
      _role = Role::Shell;
      return;
    default:
      _role = Role::Point;
  }
}

void DistanceToPoint::EndPolygon() noexcept {
  _is_met |= std::exchange(_is_inside, false);
}

void DistanceToPoint::Part(const Vertices& vertices) noexcept {
  const auto role = _role;
  const bool empty = vertices.size() == 0;
  if (role == Role::Shell) {
    _role = Role::Hole;
    _skips_holes = empty;
  }
  if (empty || (role == Role::Hole && _skips_holes) || !_is_plain || _is_met ||
      _limit < _enough) {
    return;
  }
  switch (role) {
    case Role::Point:
      return AddPoints(vertices);
    case Role::Line:
      return AddPath(vertices, /*is_ring=*/false);
    default:
      AddPath(vertices, /*is_ring=*/true);
  }
  const auto [odd, on_edge] = CrossRing(vertices, _point);
  _is_inside ^= odd;
  _is_met |= on_edge;
}

void DistanceToPoint::Add(const Point& from, const Point& to,
                          double squared) noexcept {
  if (squared < _limit) {
    _limit = squared;
    _from = from;
    _to = to;
  }
}

void DistanceToPoint::AddPoints(const Vertices& points) noexcept {
  for (duckdb::idx_t at = 0; at != points.size(); ++at) {
    if (!points.IsEmpty(at)) {
      const Point point{points.X(at), points.Y(at)};
      const auto squared = SquaredGap(point, _point);
      _is_plain &= squared < kMostSquared;
      Add(point, point, squared);
    }
  }
}

void DistanceToPoint::AddPath(const Vertices& path, bool is_ring) noexcept {
  constexpr size_t kLanes = 4;
  using Lanes = simd::Vec<double, kLanes>;
  const auto last = path.size() - 1;
  const auto at = [&](duckdb::idx_t vertex) {
    return Point{path.X(vertex), path.Y(vertex)};
  };
  if (last == 0 || (is_ring && at(0) != at(last))) {
    _is_plain &= SquaredGap(_point, at(0)) < kMostSquared &&
                 SquaredGap(_point, at(last)) < kMostSquared;
    Add(at(last), at(0), SquaredGap(_point, at(last), at(0)));
  }
  struct Corners {
    Lanes xs;
    Lanes ys;
  };
  const bool is_packed = path.Stride() == sizeof(double);
  const bool is_paired =
    path.Stride() == 2 * sizeof(double) &&
    path.DataAt(1, 0) == path.DataAt(0, 0) + sizeof(double);
  const auto corners = [&](duckdb::idx_t first) -> Corners {
    if (first + kLanes <= path.size()) {
      if (is_packed) {
        return {simd::Load<Lanes>(path.DataAt(0, first)),
                simd::Load<Lanes>(path.DataAt(1, first))};
      }
      if (is_paired) {
        const auto both =
          simd::Load<simd::Vec<double, 2 * kLanes>>(path.DataAt(0, first));
        return {__builtin_shufflevector(both, both, 0, 2, 4, 6),
                __builtin_shufflevector(both, both, 1, 3, 5, 7)};
      }
    }
    return [&]<size_t... I>(std::index_sequence<I...>) -> Corners {
      return {Lanes{path.X(std::min(first + I, last))...},
              Lanes{path.Y(std::min(first + I, last))...}};
    }(std::make_index_sequence<kLanes>{});
  };
  const auto [x, y] = _point;
  for (duckdb::idx_t first = 0; first < last && !(_limit < _enough);
       first += kLanes) {
    const auto [xs, ys] = corners(first);
    const auto [next_xs, next_ys] = corners(first + 1);
    const auto px = x - xs;
    const auto py = y - ys;
    const auto qx = x - next_xs;
    const auto qy = y - next_ys;
    const auto from_start = px * px + py * py;
    const auto from_end = qx * qx + qy * qy;
    _is_plain &= simd::AllLanes(from_start + from_end < kMostSquared);
    const auto is_nearer = (from_start < _limit) | (from_end < _limit);
    if (simd::AnyLane(is_nearer)) {
      for (size_t lane = 0; lane != kLanes; ++lane) {
        const Point from{xs[lane], ys[lane]};
        const Point to{next_xs[lane], next_ys[lane]};
        Add(from, from, from_start[lane]);
        Add(to, to, from_end[lane]);
      }
    }
    const auto dx = next_xs - xs;
    const auto dy = next_ys - ys;
    const auto along = px * dx + py * dy;
    const auto across = px * dy - py * dx;
    const auto length = dx * dx + dy * dy;
    const auto is_near =
      (along > 0.0) & (along < length) & (across * across < _limit * length);
    if (simd::AnyLane(is_near)) {
      for (size_t lane = 0; lane != kLanes; ++lane) {
        if (is_near[lane]) {
          Add({xs[lane], ys[lane]}, {next_xs[lane], next_ys[lane]},
              across[lane] * across[lane] / length[lane]);
        }
      }
    }
  }
}

void DistanceToPoint::ReadPrepared(const PlaneShape& shape,
                                   NearestEdge& edges) {
  if (shape.HasAreas() && shape.Locate(_point) != Location::Exterior) {
    _is_met = true;
    return;
  }
  auto both = shape.Bounds();
  both.Add(_point);
  _is_plain &= both.Magnitude() <= kLargestCoordinate;
  const auto [squared, from, to] = edges.Find(shape, _point, _limit, _enough);
  Add(from, to, squared);
}

std::optional<double> DistanceToPoint::Found() noexcept {
  EndPolygon();
  if (!_is_plain) {
    return std::nullopt;
  }
  if (_is_met) {
    return 0;
  }
  if (!(_limit < _farthest)) {
    return kInfinity;
  }
  if (_point == _from || _point == _to) {
    return 0;
  }
  constexpr double kUnsure = 1e-14;
  const auto size =
    Box::Of(_from, _to).Magnitude() + std::abs(_point.x) + std::abs(_point.y);
  const auto unsure = kUnsure * size;
  if (_limit < unsure * unsure || size < kLeastCoordinate) {
    return std::nullopt;
  }
  return FootOf</*AnySize=*/false>(_point, _from, _to).distance;
}

Nearest PlaneDistance::Farthest(const PlaneShape& left,
                                const PlaneShape& right) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return {};
  }
  return FindOfAnySize(left, right, [&]<bool AnySize> {
    constexpr uint64_t kPairsPerVertex = 8;
    const uint64_t vertices = left.VertexCount();
    const uint64_t others = right.VertexCount();
    MostApart<AnySize> apart{left, right};
    if (vertices * others <= kPairsPerVertex * (vertices + others)) {
      apart.Look(0, left.VertexCount(), 0, right.VertexCount());
    } else {
      VisitLeafPairs(left, right, _pairs, apart);
    }
    return apart.Found();
  });
}

void ThrowNegativeDistance() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Tolerance cannot be less than zero"));
}

}  // namespace irs::geo
