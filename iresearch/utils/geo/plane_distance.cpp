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
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::geo {
namespace {

constexpr double kInfinity = std::numeric_limits<double>::infinity();

struct Foot {
  double distance;
  Point at;
};

Foot FootOf(const Point& point, const Point& from, const Point& to) noexcept {
  const auto dx = to.x - from.x;
  const auto dy = to.y - from.y;
  const auto px = point.x - from.x;
  const auto py = point.y - from.y;
  const auto along = px * dx + py * dy;
  const auto length = dx * dx + dy * dy;
  if (!(along > 0 && along < length)) {
    const auto& end = along >= length || std::isnan(px + py) ? to : from;
    const auto ex = point.x - end.x;
    const auto ey = point.y - end.y;
    return {std::sqrt(ex * ex + ey * ey), end};
  }
  if (Side(from, to, point) == 0) {
    return {0, point};
  }
  const auto part = along / length;
  return {std::abs(px * dy - py * dx) / std::sqrt(length),
          {from.x + part * dx, from.y + part * dy}};
}

struct Candidate {
  double squared;
  uint32_t vertex;
  uint32_t edge;
};

Candidate NearestVertex(const PlaneShape& vertices,
                        const EdgeTree::Leaf& vertex_leaf,
                        const PlaneShape& edges,
                        const EdgeTree::Leaf& edge_leaf,
                        double limit) noexcept {
  Candidate nearest{.squared = limit, .vertex = 0, .edge = 0};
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
  std::array<double, EdgeTree::kFanout> from_xs;
  std::array<double, EdgeTree::kFanout> from_ys;
  std::array<double, EdgeTree::kFanout> dxs;
  std::array<double, EdgeTree::kFanout> dys;
  std::array<double, EdgeTree::kFanout> lengths;
  for (uint32_t edge = 0; edge != count; ++edge) {
    const auto dx = xs[edge + next] - xs[edge];
    const auto dy = ys[edge + next] - ys[edge];
    const auto length = dx * dx + dy * dy;
    const bool has_ends = !std::isnan(length);
    const auto from = std::isnan(xs[edge] + ys[edge]) ? edge + next : edge;
    from_xs[edge] = xs[from];
    from_ys[edge] = ys[from];
    dxs[edge] = has_ends ? dx : 0;
    dys[edge] = has_ends ? dy : 0;
    lengths[edge] = has_ends ? length : 0;
  }
  for (uint32_t at = 0; at != vertex_count; ++at) {
    if (!(bounds[at] < nearest.squared)) {
      continue;
    }
    const auto x = vertex_xs[at];
    const auto y = vertex_ys[at];
    std::array<double, EdgeTree::kFanout> squared;
    for (uint32_t edge = 0; edge != count; ++edge) {
      const auto px = x - from_xs[edge];
      const auto py = y - from_ys[edge];
      const auto along = px * dxs[edge] + py * dys[edge];
      const auto across = px * dys[edge] - py * dxs[edge];
      const auto qx = px - dxs[edge];
      const auto qy = py - dys[edge];
      const auto to_end = along <= 0 ? px * px + py * py : qx * qx + qy * qy;
      const auto to_line = across * across / lengths[edge];
      squared[edge] = along > 0 && along < lengths[edge] ? to_line : to_end;
    }
    for (uint32_t edge = 0; edge != count; ++edge) {
      if (squared[edge] < nearest.squared) {
        nearest = {.squared = squared[edge],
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
  for (const auto& run : other.Runs()) {
    if (run.role == Role::Hole) {
      continue;
    }
    const auto count = run.role == Role::Point ? run.size : 1;
    for (uint32_t at = 0; at != count; ++at) {
      const auto point = other.At(run.first + at);
      if (areas.Locate(point) != Location::Exterior) {
        nearest = {.distance = 0, .left = point, .right = point};
        return true;
      }
    }
  }
  return false;
}

double SquaredLimit(double farthest) noexcept {
  if (!(farthest > 0)) {
    return kInfinity;
  }
  const auto wide = farthest * (1 + 1e-12);
  return wide * wide;
}

class Closest {
 public:
  Closest(const PlaneShape& left, const PlaneShape& right, double enough,
          double farthest, Nearest& nearest) noexcept
    : _left{left},
      _right{right},
      _nearest{nearest},
      _enough{enough},
      _limit{SquaredLimit(farthest)} {}

  double Limit() const noexcept { return _limit; }

  bool Look(const EdgeTree::Leaf& left, const EdgeTree::Leaf& right,
            bool may_cross) noexcept {
    if (may_cross && left.connected && right.connected &&
        FindCrossing(_left, left, _right, right, _nearest)) {
      return true;
    }
    Use(NearestVertex(_left, left, _right, right, _limit), right,
        /*vertex_is_left=*/true);
    if (left.connected) {
      Use(NearestVertex(_right, right, _left, left, _limit), left,
          /*vertex_is_left=*/false);
    }
    return _nearest.distance <= _enough;
  }

 private:
  void Use(const Candidate& candidate, const EdgeTree::Leaf& edges,
           bool vertex_is_left) noexcept {
    if (!(candidate.squared < _limit)) {
      return;
    }
    _limit = candidate.squared;
    const auto& vertices = vertex_is_left ? _left : _right;
    const auto& other = vertex_is_left ? _right : _left;
    const auto point = vertices.At(candidate.vertex);
    const auto foot =
      FootOf(point, other.At(candidate.edge),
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

template<typename OnLeaf>
bool AnyLeaf(const PlaneShape& shape, OnLeaf&& on_leaf) {
  for (uint32_t at = 0; at != shape.Runs().size(); ++at) {
    const auto& run = shape.Runs()[at];
    const bool connected = run.role != Role::Point;
    const auto edges = connected ? run.size - 1 : run.size;
    for (uint32_t edge = 0; edge < edges; edge += EdgeTree::kFanout) {
      if (on_leaf(EdgeTree::Leaf{
            .first = run.first + edge,
            .run = at,
            .edges = std::min(EdgeTree::kFanout, edges - edge),
            .connected = connected,
          })) {
        return true;
      }
    }
  }
  return false;
}

}  // namespace

Nearest PlaneDistance::Between(const PlaneShape& left, const PlaneShape& right,
                               double enough, double farthest) {
  Nearest nearest;
  if (left.IsEmpty() || right.IsEmpty() || FindInside(left, right, nearest) ||
      FindInside(right, left, nearest)) {
    return nearest;
  }
  Closest closest{left, right, enough, farthest, nearest};
  constexpr uint64_t kFewPairs = 256;
  if (uint64_t{left.VertexCount()} * right.VertexCount() <= kFewPairs) {
    const bool may_cross = left.Bounds().Meets(right.Bounds());
    AnyLeaf(left, [&](const EdgeTree::Leaf& own) {
      return AnyLeaf(right, [&](const EdgeTree::Leaf& other) {
        return closest.Look(own, other, may_cross);
      });
    });
    return nearest;
  }
  const auto& left_tree = left.Tree();
  const auto& right_tree = right.Tree();
  const auto farther = [](const Pair& a, const Pair& b) {
    return a.bound > b.bound;
  };
  const auto push = [&](const EdgeTree::Node& left_node,
                        const EdgeTree::Node& right_node) {
    const auto bound =
      left_tree.BoxOf(left_node).SquaredDistance(right_tree.BoxOf(right_node));
    if (bound < closest.Limit() || bound == 0) {
      _pairs.push_back({bound, left_node, right_node});
      absl::c_push_heap(_pairs, farther);
    }
  };
  _pairs.clear();
  push(left_tree.Root(), right_tree.Root());
  while (!_pairs.empty()) {
    absl::c_pop_heap(_pairs, farther);
    const auto pair = _pairs.back();
    _pairs.pop_back();
    if (pair.bound >= closest.Limit()) {
      break;
    }
    if (pair.left.level != 0 || pair.right.level != 0) {
      if (pair.left.level >= pair.right.level) {
        left_tree.ForEachChild(pair.left, [&](const EdgeTree::Node& child) {
          push(child, pair.right);
        });
      } else {
        right_tree.ForEachChild(pair.right, [&](const EdgeTree::Node& child) {
          push(pair.left, child);
        });
      }
      continue;
    }
    if (closest.Look(left_tree.LeafOf(pair.left), right_tree.LeafOf(pair.right),
                     /*may_cross=*/pair.bound == 0)) {
      break;
    }
  }
  return nearest;
}

DistanceToPoint::DistanceToPoint(const Point& point, double enough,
                                 double farthest) noexcept
  : _point{point},
    _enough{enough * enough * (1 - 1e-12)},
    _farthest{SquaredLimit(farthest)},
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
      _is_plain &= point.IsFinite();
      Add(point, point, SquaredGap(point, _point));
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
    _is_plain &= at(0).IsFinite() && at(last).IsFinite();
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
    _is_plain &= simd::AllLanes(from_start + from_end < kInfinity);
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
  const auto [squared, from, to] = edges.Find(shape, _point, _limit, _enough);
  Add(from, to, squared);
}

std::optional<double> DistanceToPoint::Found() noexcept {
  EndPolygon();
  if (!_is_plain) {
    return std::nullopt;
  }
  if (_is_met || _limit == 0) {
    return 0;
  }
  if (!(_limit < _farthest)) {
    return kInfinity;
  }
  constexpr double kUnsure = 1e-14;
  const auto unsure = kUnsure * (Box::Of(_from, _to).Magnitude() +
                                 std::abs(_point.x) + std::abs(_point.y));
  if (_limit < unsure * unsure) {
    return std::nullopt;
  }
  return FootOf(_point, _from, _to).distance;
}

Nearest PlaneDistance::Farthest(const PlaneShape& left,
                                const PlaneShape& right) {
  Nearest farthest;
  auto squared = -1.0;
  for (uint32_t i = 0; i != left.VertexCount(); ++i) {
    const auto a = left.At(i);
    for (uint32_t j = 0; j != right.VertexCount(); ++j) {
      const auto b = right.At(j);
      const auto dx = a.x - b.x;
      const auto dy = a.y - b.y;
      if (const auto length = dx * dx + dy * dy; length > squared) {
        squared = length;
        farthest = {.distance = std::hypot(dx, dy), .left = a, .right = b};
      }
    }
  }
  return farthest;
}

void ThrowNegativeDistance() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Tolerance cannot be less than zero"));
}

}  // namespace irs::geo
