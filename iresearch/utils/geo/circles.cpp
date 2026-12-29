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
#include <cmath>
#include <numbers>
#include <span>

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
  if (turn == 0) {
    const std::array disks{Through(a, b), Through(a, c), Through(b, c)};
    return *absl::c_max_element(disks, [](const Disk& left, const Disk& right) {
      return left.squared < right.squared;
    });
  }
  const auto b_squared = bx * bx + by * by;
  const auto c_squared = cx * cx + cy * cy;
  const Point center{a.x + (cy * b_squared - by * c_squared) / turn,
                     a.y + (bx * c_squared - cx * b_squared) / turn};
  return {center, std::max({SquaredGap(center, a), SquaredGap(center, b),
                            SquaredGap(center, c)})};
}

Disk SmallestDisk(std::span<const HullVertex> points) noexcept {
  Disk disk{points[0].at, 0};
  for (size_t i = 1; i != points.size(); ++i) {
    if (disk.Holds(points[i].at)) {
      continue;
    }
    disk = {points[i].at, 0};
    for (size_t j = 0; j != i; ++j) {
      if (disk.Holds(points[j].at)) {
        continue;
      }
      disk = Through(points[i].at, points[j].at);
      for (size_t k = 0; k != j; ++k) {
        if (!disk.Holds(points[k].at)) {
          disk = Through(points[i].at, points[j].at, points[k].at);
        }
      }
    }
  }
  return disk;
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
  const auto disk = SmallestDisk(hull);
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
  _obstacles = &obstacles;
  _region = &region;
  _farthest = -1;
}

std::optional<Circle> Circles::Best() const {
  return _farthest < 0 ? std::nullopt : std::optional{_best};
}

void Circles::Keep(const Point& center, const Point& nearest, double radius) {
  _farthest = radius;
  _best = {center, nearest, radius};
}

void Circles::Try(const Point& center) {
  if (_region->Locate(center) == Location::Exterior) {
    return;
  }
  const auto edge =
    _edges.Find(*_obstacles, center, kInfinity, _farthest * _farthest);
  if (const auto gap = std::sqrt(edge.squared); gap > _farthest) {
    Keep(center, FootOn(center, edge.from, edge.to), gap);
  }
}

void Circles::Push(const Point& center, double half) {
  const auto reach = half * std::numbers::sqrt2;
  const bool is_outside = _region->Locate(center) == Location::Exterior;
  const bool is_own = _obstacles == _region;
  if (is_outside && !is_own &&
      _edges.Find(*_region, center, reach * reach).squared >= reach * reach) {
    return;
  }
  const auto edge = _edges.Find(*_obstacles, center);
  const auto gap = std::sqrt(edge.squared);
  if (!is_outside && gap > _farthest) {
    Keep(center, FootOn(center, edge.from, edge.to), gap);
  }
  const auto most = is_outside && is_own ? reach - gap : reach + gap;
  if (most <= _farthest || most <= 0) {
    return;
  }
  _cells.push_back({center, half, most});
  absl::c_push_heap(_cells, [](const Cell& left, const Cell& right) {
    return left.most < right.most;
  });
}

void Circles::CollectAround(const Point& center, double around) {
  const auto limit = _farthest + 2 * around;
  const auto box = Box::Of(center, center);
  _near.clear();
  _obstacles->Tree().ForEachLeaf(
    _open,
    [&](const Box& other) {
      return other.SquaredDistance(box) <= limit * limit;
    },
    [&](const EdgeTree::Leaf& leaf) {
      const auto next = leaf.connected ? 1U : 0U;
      for (auto edge = leaf.first; edge != leaf.first + leaf.edges; ++edge) {
        const auto from = _obstacles->At(edge);
        const auto to = _obstacles->At(edge + next);
        if (SquaredGap(center, from, to) <= limit * limit) {
          _near.push_back({from, to});
        }
      }
    });
}

void Circles::TryNear(const Point& center) {
  const auto enough = _farthest * _farthest;
  auto squared = kInfinity;
  const Edge* nearest = nullptr;
  for (const auto& edge : _near) {
    if (const auto gap = SquaredGap(center, edge.from, edge.to);
        gap < squared) {
      squared = gap;
      nearest = &edge;
      if (squared <= enough) {
        return;
      }
    }
  }
  if (nearest && _region->Locate(center) != Location::Exterior) {
    Keep(center, FootOn(center, nearest->from, nearest->to),
         std::sqrt(squared));
  }
}

void Circles::Refine(double step) {
  constexpr int kDirections = 8;
  constexpr int kTries = 3;
  constexpr double kTurn = 2 * std::numbers::pi / kDirections;
  constexpr double kFinest = 1e-13;
  constexpr double kSteps = 8;
  const auto finest = kFinest * (std::abs(_best.center.x) +
                                 std::abs(_best.center.y) + _best.radius);
  auto origin = _best.center;
  double around = 0;
  double offset = 0;
  for (int failed = 0; step > finest;) {
    const auto center = _best.center;
    if (std::sqrt(SquaredGap(center, origin)) + step > around ||
        step * kSteps * kSteps < around) {
      origin = center;
      around = kSteps * step;
      CollectAround(origin, around);
    }
    const auto before = _farthest;
    for (int direction = 0; direction != kDirections; ++direction) {
      const auto angle = kTurn * (direction + offset);
      TryNear(
        {center.x + step * std::cos(angle), center.y + step * std::sin(angle)});
    }
    offset = std::fmod(offset + std::numbers::phi, 1);
    failed = _farthest > before ? 0 : failed + 1;
    if (failed == kTries) {
      step /= 2;
      failed = 0;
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
  if (_obstacles != _region) {
    for (uint32_t at = 0; at != _region->VertexCount(); ++at) {
      Try(_region->At(at));
    }
  }
  if (side == 0) {
    return;
  }
  constexpr double kMostCells = 32;
  const auto cell = std::max(side, std::max(width, height) / kMostCells);
  for (auto x = low.x + cell / 2; x < high.x + cell / 2; x += cell) {
    for (auto y = low.y + cell / 2; y < high.y + cell / 2; y += cell) {
      Push({x, y}, cell / 2);
    }
  }
  while (!_cells.empty() && _farthest <= enough) {
    absl::c_pop_heap(_cells, [](const Cell& left, const Cell& right) {
      return left.most < right.most;
    });
    const auto [center, half, most] = _cells.back();
    _cells.pop_back();
    const bool is_decided = !std::isinf(enough) && most <= enough;
    if (is_decided || most <= _farthest + tolerance) {
      break;
    }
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
  if (!_voronoi.Read(_sites.Points(), _region->Bounds())) {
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
    if (found.squared < least) {
      least = found.squared;
      const auto foot = point == found.from ? found.to
                        : point == found.to
                          ? found.from
                          : FootOn(point, found.from, found.to);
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
    right = std::max(right, edge + 1);
    while (along(right + 1) > along(right)) {
      ++right;
    }
    top = std::max(top, right);
    while (across(top + 1) > across(top)) {
      ++top;
    }
    left = std::max(left, top);
    while (along(left + 1) < along(left)) {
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
                                        double fraction) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return std::nullopt;
  }
  NearestEdge edges;
  double most = 0;
  for (const bool is_left : {true, false}) {
    const auto& from = is_left ? left : right;
    const auto& to = is_left ? right : left;
    ForEachPlace(from, fraction, [&](const Point& point) {
      most = std::max(most, edges.Find(to, point, kInfinity, most).squared);
    });
  }
  return std::isinf(most) ? std::nullopt : std::optional{std::sqrt(most)};
}

std::optional<double> FrechetDistance(const PlaneShape& left,
                                      const PlaneShape& right,
                                      double fraction) {
  std::vector<Point> columns;
  ForEachPlace(right, fraction,
               [&](const Point& point) { columns.push_back(point); });
  if (columns.empty()) {
    return std::nullopt;
  }
  std::vector<double> before(columns.size(), kInfinity);
  std::vector<double> row(columns.size());
  bool is_first = true;
  ForEachPlace(left, fraction, [&](const Point& point) {
    for (size_t at = 0; at != columns.size(); ++at) {
      const auto gap = SquaredGap(point, columns[at]);
      const auto reached =
        at == 0 ? (is_first ? 0 : before[0])
                : std::min({before[at], before[at - 1], row[at - 1]});
      row[at] = std::max(gap, reached);
    }
    is_first = false;
    before.swap(row);
  });
  return is_first ? std::nullopt : std::optional{std::sqrt(before.back())};
}

}  // namespace irs::geo
