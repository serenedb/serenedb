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

#include "iresearch/utils/geo/circles.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numbers>
#include <numeric>
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/point_inside.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::geo {
namespace {

constexpr double kInfinity = std::numeric_limits<double>::infinity();

struct Disk {
  bool Holds(const Point& point) const noexcept {
    constexpr double kSlack = 1 + 1e-14;
    return SquaredGap(center, point) <= squared * kSlack;
  }

  Point center;
  double squared;
};

Disk Through(const Point& a, const Point& b) noexcept {
  const Point center{std::midpoint(a.x, b.x), std::midpoint(a.y, b.y)};
  return {center, std::max(SquaredGap(center, a), SquaredGap(center, b))};
}

Disk Through(const Point& a, const Point& b, const Point& c) noexcept {
  const auto bx = b.x - a.x;
  const auto by = b.y - a.y;
  const auto cx = c.x - a.x;
  const auto cy = c.y - a.y;
  const auto turn = 2 * (bx * cy - by * cx);
  SDB_ASSERT(turn != 0);
  const auto b_squared = bx * bx + by * by;
  const auto c_squared = cx * cx + cy * cy;
  const Point center{a.x + (cy * b_squared - by * c_squared) / turn,
                     a.y + (bx * c_squared - cx * b_squared) / turn};
  return {center, std::max({SquaredGap(center, a), SquaredGap(center, b),
                            SquaredGap(center, c)})};
}

std::vector<Point> Scattered(std::span<const HullVertex> ring) {
  constexpr size_t kFew = 64;
  constexpr double kGoldenPart = 0.6180339887498949;
  const auto size = ring.size();
  size_t step = 1;
  if (size > kFew) {
    step = static_cast<size_t>(kGoldenPart * static_cast<double>(size));
    while (std::gcd(step, size) != 1) {
      ++step;
    }
  }
  std::vector<Point> points;
  points.reserve(size);
  for (size_t at = 0; points.size() != size;
       at += at + step < size ? step : step - size) {
    points.push_back(ring[at].at);
  }
  return points;
}

Disk SmallestDisk(std::span<const Point> points) noexcept {
  Disk disk{points[0], 0};
  for (size_t i = 1; i != points.size(); ++i) {
    if (disk.Holds(points[i])) {
      continue;
    }
    disk = {points[i], 0};
    for (size_t j = 0; j != i; ++j) {
      if (disk.Holds(points[j])) {
        continue;
      }
      disk = Through(points[i], points[j]);
      for (size_t k = 0; k != j; ++k) {
        if (!disk.Holds(points[k])) {
          disk = Through(points[i], points[j], points[k]);
        }
      }
    }
  }
  return disk;
}

struct Climb {
  double rise;
  Point move;
};

std::optional<Climb> HighestClimb(std::span<const ClimbBound> bounds) noexcept {
  using Vector = std::array<double, 3>;
  constexpr int kMostRounds = 200;
  constexpr double kSlack = 1e-12;
  const auto dot = [](const Vector& left, const Vector& right) {
    return left[0] * right[0] + left[1] * right[1] + left[2] * right[2];
  };
  const auto cross = [](const Vector& left, const Vector& right) {
    return Vector{left[1] * right[2] - left[2] * right[1],
                  left[2] * right[0] - left[0] * right[2],
                  left[0] * right[1] - left[1] * right[0]};
  };
  const auto normal_of = [&](size_t bound) {
    const auto& [slack, weight, away] = bounds[bound];
    return Vector{weight, -away.x, -away.y};
  };
  std::array<size_t, 3> tight{0, 1, 2};
  for (int round = 0; round != kMostRounds; ++round) {
    const auto a = normal_of(tight[0]);
    const auto b = normal_of(tight[1]);
    const auto c = normal_of(tight[2]);
    std::array duals{cross(b, c), cross(c, a), cross(a, b)};
    const auto determinant = dot(a, duals[0]);
    if (determinant == 0) {
      return std::nullopt;
    }
    Vector top{};
    for (size_t at = 0; at != tight.size(); ++at) {
      for (size_t axis = 0; axis != top.size(); ++axis) {
        duals[at][axis] /= determinant;
        top[axis] += bounds[tight[at]].slack * duals[at][axis];
      }
    }
    auto worst = kSlack;
    auto entering = bounds.size();
    for (size_t at = 0; at != bounds.size(); ++at) {
      const auto over = dot(normal_of(at), top) - bounds[at].slack;
      if (over > worst) {
        worst = over;
        entering = at;
      }
    }
    if (entering == bounds.size()) {
      return Climb{top[0], {top[1], top[2]}};
    }
    auto least = kInfinity;
    auto leaving = tight.size();
    for (size_t at = 0; at != tight.size(); ++at) {
      const auto share = dot(duals[at], normal_of(entering));
      if (share > kSlack && duals[at][0] / share < least) {
        least = duals[at][0] / share;
        leaving = at;
      }
    }
    if (leaving == tight.size()) {
      return std::nullopt;
    }
    tight[leaving] = entering;
  }
  return std::nullopt;
}

}  // namespace

std::optional<Circle> Circles::Around(const PlaneShape& shape) {
  if (shape.IsEmpty()) {
    return std::nullopt;
  }
  auto hull = _hull.Compute(shape);
  if (hull.size() > 1 && hull.front().at == hull.back().at) {
    hull = hull.first(hull.size() - 1);
  }
  const auto disk = SmallestDisk(Scattered(hull));
  double squared = 0;
  auto farthest = hull[0].at;
  for (const auto& vertex : hull) {
    if (const auto gap = SquaredGap(disk.center, vertex.at); gap > squared) {
      squared = gap;
      farthest = vertex.at;
    }
  }
  return Circle{disk.center, farthest, std::sqrt(squared)};
}

void Circles::Start(const PlaneShape& obstacles, const PlaneShape& region) {
  constexpr double kFinest = 4 * std::numeric_limits<double>::epsilon();
  _obstacles = &obstacles;
  _region = &region;
  _farthest = -1;
  _finest = kFinest * region.Bounds().Magnitude();
}

std::optional<Circle> Circles::Best() const {
  return _farthest < 0 ? std::nullopt : std::optional{_best};
}

void Circles::Keep(const Point& center, const Point& nearest, double radius) {
  _farthest = radius;
  _best = {center, nearest, radius};
}

void Circles::Try(const Point& center) {
  if (_region->Locate(center) != Location::Exterior) {
    TryInside(center);
  }
}

void Circles::TryInside(const Point& center) {
  const auto known = std::max(_farthest, 0.0);
  const auto edge = _edges.Find(*_obstacles, center, kInfinity, known * known);
  if (const auto gap = std::sqrt(edge.measure); gap > _farthest) {
    Keep(center, EdgeFoot{center, edge.from, edge.to}.At(), gap);
  }
}

void Circles::Push(const Point& center, double half) {
  const auto reach = half * std::numbers::sqrt2;
  const bool is_outside = _region->Locate(center) == Location::Exterior;
  const bool is_own = _obstacles == _region;
  if (is_outside && !is_own) {
    const auto beside = _edges.Find(*_region, center, reach * reach);
    if (beside.measure >= reach * reach) {
      return;
    }
    TryInside(EdgeFoot{center, beside.from, beside.to}.At());
  }
  const auto edge = _edges.Find(*_obstacles, center);
  const auto gap = std::sqrt(edge.measure);
  if (!is_outside && gap > _farthest) {
    Keep(center, EdgeFoot{center, edge.from, edge.to}.At(), gap);
  }
  const auto most = is_outside && is_own ? reach - gap : reach + gap;
  if (most <= _farthest || most <= 0 || half < _finest) {
    return;
  }
  _cells.push_back({center, half, most});
  absl::c_push_heap(_cells, [](const Cell& left, const Cell& right) {
    return left.most < right.most;
  });
}

void Circles::CollectBounds(double step, double margin) {
  constexpr double kReach = 4;
  constexpr double kWalls = 2;
  _bounds.clear();
  for (const auto& away :
       {Point{-1, 0}, Point{1, 0}, Point{0, -1}, Point{0, 1}}) {
    _bounds.push_back({.slack = kWalls, .weight = 1, .away = away});
  }
  const auto& center = _best.center;
  const auto box = Box::Of(center, center);
  const auto for_each_edge = [&](const PlaneShape& shape, double limit,
                                 auto&& on_edge) {
    shape.Tree().ForEachLeaf(
      _open,
      [&](const Box& other) {
        return other.SquaredDistance(box) <= limit * limit;
      },
      [&](const EdgeTree::Leaf& leaf) {
        const auto next = leaf.connected ? 1U : 0U;
        for (auto edge = leaf.first; edge != leaf.first + leaf.edges; ++edge) {
          const auto from = shape.At(edge);
          const auto to = shape.At(edge + next);
          if (SquaredGap(center, from, to) <= limit * limit) {
            on_edge(leaf.run, from, to);
          }
        }
      });
  };
  for_each_edge(*_obstacles, _farthest + kReach * step,
                [&](uint32_t, const Point& from, const Point& to) {
                  const auto part = EdgeFoot{center, from, to}.Part();
                  const auto dx = to.x - from.x;
                  const auto dy = to.y - from.y;
                  const auto across =
                    (center.x - from.x) * dy - (center.y - from.y) * dx;
                  const bool is_beside = part > 0 && part < 1 && across != 0;
                  const auto& end = part <= 0 ? from : to;
                  const auto side = across > 0 ? 1 : -1;
                  const auto x = is_beside ? side * dy : center.x - end.x;
                  const auto y = is_beside ? -side * dx : center.y - end.y;
                  const auto length = std::sqrt(x * x + y * y);
                  const auto gap = is_beside ? side * across / length : length;
                  if (length > 0) {
                    _bounds.push_back({.slack = (gap - _farthest) / step,
                                       .weight = 1,
                                       .away = {x / length, y / length}});
                  }
                });
  if (_region == _obstacles) {
    return;
  }
  for_each_edge(
    *_region, kReach * step,
    [&](uint32_t run, const Point& from, const Point& to) {
      const bool on_left = _region->IsCounterClockwise(run) ==
                           (_region->Runs()[run].role == Role::Shell);
      const auto side = on_left ? 1 : -1;
      const auto x = side * (from.y - to.y);
      const auto y = side * (to.x - from.x);
      const auto length = std::sqrt(x * x + y * y);
      const Point away{x / length, y / length};
      const auto inside =
        (center.x - from.x) * away.x + (center.y - from.y) * away.y;
      if (inside >= 0 || inside >= -margin) {
        _bounds.push_back(
          {.slack = (inside - margin) / step, .weight = 0, .away = away});
      }
    });
}

void Circles::Refine(double step) {
  constexpr int kMostRounds = 200;
  constexpr double kFinest = 1e-15;
  constexpr double kGrowth = 4;
  const auto& [low, high] = _region->Bounds();
  const auto largest = std::max(high.x - low.x, high.y - low.y);
  const auto finest = kFinest * _region->Bounds().Magnitude();
  double margin = 0;
  for (int round = 0; round != kMostRounds && _farthest > 0; ++round) {
    CollectBounds(step, margin);
    const auto climb = HighestClimb(_bounds);
    if (!climb || !(climb->rise * step > finest)) {
      return;
    }
    const auto before = _farthest;
    Try({_best.center.x + step * climb->move.x,
         _best.center.y + step * climb->move.y});
    if (_farthest - before > climb->rise * step / 2) {
      step = std::min(step * kGrowth, largest);
    } else if (margin == 0) {
      margin = finest;
    } else {
      step /= kGrowth;
    }
  }
}

void Circles::Search(double tolerance, double enough) {
  const auto& [low, high] = _region->Bounds();
  const auto width = high.x - low.x;
  const auto height = high.y - low.y;
  const auto side = std::min(width, height) > 0 ? std::min(width, height)
                                                : std::max(width, height);
  _cells.clear();
  if (_obstacles == _region) {
    Try(_region->At(0));
    if (const auto inside = PointInside(*_region)) {
      Try(inside->at);
    }
  } else {
    for (uint32_t at = 0; at != _region->VertexCount(); ++at) {
      Try(_region->At(at));
    }
  }
  if (side == 0) {
    return;
  }
  constexpr double kMostCells = 32;
  const auto cell = std::max(side, std::max(width, height) / kMostCells);
  const auto cells_in = [&](double size) {
    return std::min(std::ceil(size / cell), kMostCells);
  };
  const auto columns = cells_in(width);
  const auto rows = cells_in(height);
  for (double column = 0; column != columns; ++column) {
    for (double row = 0; row != rows; ++row) {
      Push({low.x + (column + 0.5) * cell, low.y + (row + 0.5) * cell},
           cell / 2);
    }
  }
  constexpr double kThinPart = 1e-2;
  constexpr uint32_t kMostThin = 2000;
  const bool goes_on = _obstacles == _region && std::isinf(enough);
  uint32_t thin = 0;
  while (!_cells.empty() && _farthest <= enough) {
    absl::c_pop_heap(_cells, [](const Cell& left, const Cell& right) {
      return left.most < right.most;
    });
    const auto [center, half, most] = _cells.back();
    _cells.pop_back();
    const bool is_decided = !std::isinf(enough) && most <= enough;
    const bool is_close = most <= _farthest + tolerance;
    const bool is_thin =
      goes_on && most > _farthest * (1 + kThinPart) && thin != kMostThin;
    if (is_decided || (is_close && !is_thin)) {
      break;
    }
    thin += is_close;
    const auto quarter = half / 2;
    for (const auto dx : {-quarter, quarter}) {
      for (const auto dy : {-quarter, quarter}) {
        Push({center.x + dx, center.y + dy}, quarter);
      }
    }
  }
  if (_farthest >= 0 && std::isinf(enough)) {
    Refine(tolerance);
  }
}

void Circles::TryCrossings(const Point& site, const Point& from,
                           const Point& to) {
  const auto box = Box::Of(from, to);
  _region->Tree().ForEachLeaf(
    _open, [&](const Box& other) { return box.Meets(other); },
    [&](const EdgeTree::Leaf& leaf) {
      for (auto edge = leaf.first; edge != leaf.first + leaf.edges; ++edge) {
        const auto meeting =
          MeetingOf(from, to, _region->At(edge), _region->At(edge + 1));
        for (uint32_t at = 0; at != meeting.count; ++at) {
          const auto& point = meeting.points[at];
          if (const auto gap = std::sqrt(SquaredGap(point, site));
              gap > _farthest) {
            Keep(point, site, gap);
          }
        }
      }
    });
}

void Circles::SearchBetweenPoints() {
  for (uint32_t at = 0; at != _region->VertexCount(); ++at) {
    Try(_region->At(at));
  }
  _sites.Read(*_obstacles, _obstacles->Runs());
  const auto& [low, high] = _region->Bounds();
  const auto size = std::max(high.x - low.x, high.y - low.y);
  if (!_voronoi.Read(_sites.Points(), _region->Bounds().Grown(size))) {
    return;
  }
  _walls.Clear(/*has_z=*/false);
  _voronoi.AddEdges(_walls);
  const auto try_end = [&](const Line& wall, uint32_t vertex) {
    const auto at = _walls.At(vertex);
    const auto& site = _sites.At(wall.source.line);
    const auto gap = std::sqrt(SquaredGap(at, site));
    if (gap > _farthest && _region->Locate(at) != Location::Exterior) {
      Keep(at, site, gap);
    }
  };
  for (const auto& wall : _walls.Lines()) {
    try_end(wall, wall.first);
    try_end(wall, wall.Last());
  }
  for (const auto& wall : _walls.Lines()) {
    const auto from = _walls.At(wall.first);
    const auto to = _walls.At(wall.Last());
    const auto& site = _sites.At(wall.source.line);
    if (std::max(SquaredGap(from, site), SquaredGap(to, site)) >
        _farthest * _farthest) {
      TryCrossings(site, from, to);
    }
  }
}

std::optional<Circle> Circles::Inside(const PlaneShape& areas) {
  constexpr double kPart = 1e-3;
  const auto& [low, high] = areas.Bounds();
  Start(areas, areas);
  Search(kPart * std::max(high.x - low.x, high.y - low.y), kInfinity);
  return Best();
}

std::optional<Circle> Circles::Between(const PlaneShape& obstacles,
                                       const PlaneShape& region,
                                       double tolerance) {
  Start(obstacles, region);
  if (!obstacles.HasAreas() && !obstacles.HasLines()) {
    SearchBetweenPoints();
    return Best();
  }
  constexpr double kPart = 1e-3;
  const auto& [low, high] = region.Bounds();
  const auto usual = kPart * std::max(high.x - low.x, high.y - low.y);
  Search(tolerance > 0 ? tolerance : usual, kInfinity);
  return Best();
}

std::optional<Circle> Circles::FarthestWithin(const PlaneShape& shape,
                                              const PlaneShape& region,
                                              double enough) {
  constexpr double kPart = 1e-9;
  const auto& [low, high] = region.Bounds();
  Start(shape, region);
  Search(kPart * std::max(high.x - low.x, high.y - low.y), enough);
  return Best();
}

std::optional<Clearance> ClearanceOf(const PlaneShape& shape) {
  NearestEdge edges;
  auto least = kInfinity;
  Clearance clearance{};
  for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
    const auto point = shape.At(at);
    const auto found = edges.Find(
      shape, point, least, 0, [&](const Point& from, const Point& to) {
        const bool at_from = point == from;
        const bool at_to = point == to;
        if (at_from && at_to) {
          return kInfinity;
        }
        return at_from ? SquaredGap(point, to)
               : at_to ? SquaredGap(point, from)
                       : SquaredGap(point, from, to);
      });
    if (found.measure < least) {
      least = found.measure;
      const auto foot = point == found.from ? found.to
                        : point == found.to
                          ? found.from
                          : EdgeFoot{point, found.from, found.to}.At();
      clearance = {std::sqrt(least), point, foot};
    }
  }
  if (std::isinf(least)) {
    return std::nullopt;
  }
  return clearance;
}

std::vector<Point> OrientedEnvelope(const PlaneShape& shape) {
  ConvexHull convex_hull;
  const auto hull = convex_hull.Compute(shape);
  if (hull.size() < 4) {
    std::vector<Point> points;
    for (const auto& vertex : hull) {
      points.push_back(vertex.at);
    }
    return points;
  }
  const auto count = hull.size() - 1;
  const auto at = [&](size_t vertex) { return hull[vertex % count].at; };
  std::vector<Point> best;
  auto least = kInfinity;
  size_t right = 1;
  size_t top = 1;
  size_t left = 1;
  for (size_t edge = 0; edge != count; ++edge) {
    const auto from = at(edge);
    const auto to = at(edge + 1);
    const auto length = std::sqrt(SquaredGap(from, to));
    const auto ux = (to.x - from.x) / length;
    const auto uy = (to.y - from.y) / length;
    const auto along = [&](size_t vertex) {
      const auto point = at(vertex);
      return (point.x - from.x) * ux + (point.y - from.y) * uy;
    };
    const auto across = [&](size_t vertex) {
      const auto point = at(vertex);
      return (point.x - from.x) * uy - (point.y - from.y) * ux;
    };
    const auto goes_along = [&](size_t vertex) {
      const auto before = at(vertex);
      const auto after = at(vertex + 1);
      return (after.x - before.x) * ux + (after.y - before.y) * uy;
    };
    const auto goes_across = [&](size_t vertex) {
      const auto before = at(vertex);
      const auto after = at(vertex + 1);
      return (after.x - before.x) * uy - (after.y - before.y) * ux;
    };
    const auto end = edge + count;
    right = std::max(right, edge + 1);
    while (right != end && goes_along(right) > 0) {
      ++right;
    }
    top = std::max(top, right);
    while (top != end && goes_across(top) > 0) {
      ++top;
    }
    left = std::max(left, top);
    while (left != end && goes_along(left) < 0) {
      ++left;
    }
    const auto most = along(right);
    const auto start = along(left);
    const auto height = across(top);
    if (const auto area = (most - start) * height; area < least) {
      least = area;
      constexpr double kSlack = 1e-14;
      const auto slack = kSlack * shape.Bounds().Magnitude();
      const auto corner = [&](double a, double b) {
        const Point place{from.x + a * ux + b * uy, from.y + a * uy - b * ux};
        for (const auto vertex : {edge, edge + 1, right, top, left}) {
          if (SquaredGap(place, at(vertex)) <= slack * slack) {
            return at(vertex);
          }
        }
        return place;
      };
      best = {corner(start, 0), corner(start, height), corner(most, height),
              corner(most, 0)};
      best.push_back(best.front());
    }
  }
  return best;
}

namespace {

template<typename OnPoint>
void ForEachPlace(const PlaneShape& shape, double fraction,
                  OnPoint&& on_point) {
  const auto parts =
    fraction > 0 ? static_cast<uint32_t>(std::rint(1 / fraction)) : 1;
  const auto use = [&](const Point& point) {
    if (point.IsFinite()) {
      on_point(point);
    }
  };
  for (const auto& run : shape.Runs()) {
    const auto last = run.first + run.size - 1;
    for (auto at = run.first; at <= last; ++at) {
      const auto from = shape.At(at);
      use(from);
      if (run.role == Role::Point || at == last) {
        continue;
      }
      const auto to = shape.At(at + 1);
      for (uint32_t part = 1; part < parts; ++part) {
        use({from.x + part * ((to.x - from.x) / parts),
             from.y + part * ((to.y - from.y) / parts)});
      }
    }
  }
}

}  // namespace

std::optional<double> HausdorffDistance(const PlaneShape& left,
                                        const PlaneShape& right,
                                        double fraction,
                                        duckdb::ClientContext& context) {
  constexpr uint32_t kPlacesPerCheck = 4096;
  if (left.IsEmpty() || right.IsEmpty()) {
    return std::nullopt;
  }
  const auto distance = Resolve(AreHuge(left, right), [&]<bool AnySize> {
    NearestEdge edges;
    double most = 0;
    uint32_t places = 0;
    for (const bool is_left : {true, false}) {
      const auto& from = is_left ? left : right;
      const auto& to = is_left ? right : left;
      ForEachPlace(from, fraction, [&](const Point& point) {
        most = std::max(
          most, edges.Find<AnySize>(to, point, kInfinity, most).measure);
        if (++places % kPlacesPerCheck == 0) {
          context.InterruptCheck();
        }
      });
    }
    return AnySize ? most : std::sqrt(most);
  });
  return std::isinf(distance) ? std::nullopt : std::optional{distance};
}

std::optional<double> FrechetDistance(const PlaneShape& left,
                                      const PlaneShape& right,
                                      double fraction) {
  std::vector<Point> columns;
  ForEachPlace(right, fraction,
               [&](const Point& point) { columns.push_back(point); });
  if (columns.empty() || left.IsEmpty()) {
    return std::nullopt;
  }
  const auto distance = Resolve(AreHuge(left, right), [&]<bool AnySize> {
    std::vector<double> before(columns.size(), kInfinity);
    std::vector<double> row(columns.size());
    bool is_first = true;
    ForEachPlace(left, fraction, [&](const Point& point) {
      for (size_t at = 0; at != columns.size(); ++at) {
        const auto gap = MeasureOf<AnySize>(
          {point.x - columns[at].x, point.y - columns[at].y});
        const auto reached =
          at == 0 ? (is_first ? 0 : before[0])
                  : std::min({before[at], before[at - 1], row[at - 1]});
        row[at] = std::max(gap, reached);
      }
      is_first = false;
      before.swap(row);
    });
    return AnySize ? before.back() : std::sqrt(before.back());
  });
  return std::isinf(distance) ? std::nullopt : std::optional{distance};
}

}  // namespace irs::geo
