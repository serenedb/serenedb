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

#include "iresearch/utils/geo/reach.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>
#include <span>
#include <vector>

#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

struct Range {
  static Range Nothing() noexcept {
    constexpr auto kInfinity = std::numeric_limits<double>::infinity();
    return {kInfinity, -kInfinity};
  }

  void Join(const Range& other) noexcept {
    if (other.low <= other.high) {
      low = std::min(low, other.low);
      high = std::max(high, other.high);
    }
  }

  void Limit(double from, double by, double least, double most) noexcept {
    if (by == 0) {
      if (from < least || from > most) {
        *this = Nothing();
      }
      return;
    }
    const auto first = (least - from) / by;
    const auto last = (most - from) / by;
    low = std::max(low, std::min(first, last));
    high = std::min(high, std::max(first, last));
  }

  double low;
  double high;
};

struct Way {
  Range NearPoint(const Point& point, double distance) const noexcept {
    const auto x = start.x - point.x;
    const auto y = start.y - point.y;
    const auto squared = dx * dx + dy * dy;
    const auto far = x * x + y * y - distance * distance;
    if (squared == 0) {
      return far <= 0 ? Range{0, 1} : Range::Nothing();
    }
    const auto along = x * dx + y * dy;
    const auto root = along * along - squared * far;
    if (root < 0) {
      return Range::Nothing();
    }
    const auto half = std::sqrt(root);
    return {(-along - half) / squared, (-along + half) / squared};
  }

  Range NearEdge(const Point& from, const Point& to,
                 double distance) const noexcept {
    auto near = NearPoint(from, distance);
    const auto ex = to.x - from.x;
    const auto ey = to.y - from.y;
    const auto length = ex * ex + ey * ey;
    if (length == 0) {
      return near;
    }
    near.Join(NearPoint(to, distance));
    const auto x = start.x - from.x;
    const auto y = start.y - from.y;
    const auto wide = distance * std::sqrt(length);
    Range beside{0, 1};
    beside.Limit(x * ex + y * ey, dx * ex + dy * ey, 0, length);
    beside.Limit(x * ey - y * ex, dx * ey - dy * ex, -wide, wide);
    near.Join(beside);
    return near;
  }

  Point At(double part) const noexcept {
    return {start.x + part * dx, start.y + part * dy};
  }

  Point start;
  double dx;
  double dy;
};

PlaneShape Scaled(const PlaneShape& shape, int exponent) {
  using enum duckdb::GeometryType;
  PlaneShape scaled;
  std::vector<Point> points;
  for (const auto& run : shape.Runs()) {
    points.clear();
    for (auto at = run.first; at != run.first + run.size; ++at) {
      const auto [x, y] = shape.At(at);
      points.push_back({std::scalbn(x, exponent), std::scalbn(y, exponent)});
    }
    if (run.role != Role::Hole) {
      const auto type = run.role == Role::Point  ? MULTIPOINT
                        : run.role == Role::Line ? LINESTRING
                                                 : POLYGON;
      scaled.Begin({type, duckdb::VertexType::XY}, 1);
    }
    scaled.Part(VerticesOf(points));
  }
  return scaled;
}

}  // namespace

bool Reach::CoversEdge(const PlaneShape& from, const Point& start,
                       const Point& end, double distance) {
  constexpr double kSmallestGap = 1e-12;
  const Way way{start, end.x - start.x, end.y - start.y};
  const auto box = Box::Of(start, end);
  const auto squared = distance * distance;
  _spans.clear();
  from.Tree().ForEachLeaf(
    _open,
    [&](const Box& other) { return box.SquaredDistance(other) <= squared; },
    [&](const EdgeTree::Leaf& leaf) {
      const auto next = leaf.connected ? 1U : 0U;
      for (auto edge = leaf.first; edge != leaf.first + leaf.edges; ++edge) {
        const auto near =
          way.NearEdge(from.At(edge), from.At(edge + next), distance);
        if (near.low <= near.high && near.high >= 0 && near.low <= 1) {
          _spans.push_back({near.low, near.high});
        }
      }
    });
  ordering::UnstableSort(std::span{_spans},
                         [](const Span& left, const Span& right) {
                           return left.first < right.first;
                         });
  double covered = 0;
  const auto is_gap = [&](double until) {
    return until - covered > kSmallestGap &&
           from.Locate(way.At(std::midpoint(covered, until))) ==
             Location::Exterior;
  };
  for (const auto& span : _spans) {
    if (is_gap(std::min(span.first, 1.0))) {
      return false;
    }
    covered = std::max(covered, span.last);
  }
  if (_spans.empty() && way.dx == 0 && way.dy == 0) {
    return from.Locate(start) != Location::Exterior;
  }
  return !is_gap(1);
}

bool Reach::CoversInside(const PlaneShape& from, const PlaneShape& shape,
                         double distance) {
  constexpr double kSlack = 1 + 1e-9;
  PlaneResult grown;
  _buffer.Compute(from, distance, {}, grown);
  for (const auto& ring : grown.Rings().Lines()) {
    if (!ring.source.is_hole) {
      continue;
    }
    PlaneShape hole;
    hole.Begin({duckdb::GeometryType::POLYGON, duckdb::VertexType::XY}, 1);
    hole.Part(PlaneResult::VerticesOf(grown.Rings(), ring.first, ring.size));
    hole.End();
    if (!hole.Bounds().Meets(shape.Bounds())) {
      continue;
    }
    const auto farthest = _circles.FarthestWithin(from, hole, distance);
    if (farthest && farthest->radius > distance * kSlack &&
        shape.Locate(farthest->center) != Location::Exterior) {
      return false;
    }
  }
  return true;
}

bool Reach::Covers(const PlaneShape& from, const PlaneShape& shape,
                   double distance) {
  if (from.IsEmpty() || shape.IsEmpty()) {
    return false;
  }
  constexpr double kSlack = 4 * std::numeric_limits<double>::epsilon();
  const auto magnitude =
    std::max(from.Bounds().Magnitude(), shape.Bounds().Magnitude());
  const auto largest = std::max(magnitude, distance);
  if (std::isfinite(largest) && largest > kLargestCoordinate) {
    const auto exponent = -std::ilogb(largest);
    return Covers(Scaled(from, exponent), Scaled(shape, exponent),
                  std::scalbn(distance, exponent));
  }
  const auto wide = distance == 0 ? 0 : distance + kSlack * magnitude;
  for (const auto& run : shape.Runs()) {
    const bool is_points = run.role == Role::Point;
    const auto last = run.first + run.size - 1;
    for (auto at = run.first; is_points ? at <= last : at != last; ++at) {
      if (!CoversEdge(from, shape.At(at), shape.At(is_points ? at : at + 1),
                      wide)) {
        return false;
      }
    }
  }
  if (!shape.HasAreas()) {
    return true;
  }
  if (distance > 0) {
    return CoversInside(from, shape, distance);
  }
  if (!from.HasAreas()) {
    return false;
  }
  PlaneResult rest;
  Overlay{"ST_DFullyWithin"}.ComputePair(OverlayKind::Difference, shape, from,
                                         0, rest);
  return rest.Area() == 0;
}

}  // namespace irs::geo
