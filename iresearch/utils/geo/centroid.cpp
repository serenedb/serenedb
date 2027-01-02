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

#include "iresearch/utils/geo/centroid.hpp"

#include <algorithm>
#include <cmath>
#include <numbers>

namespace irs::geo {
namespace {

using duckdb::idx_t;

struct Balance {
  void Add(double x, double y, double weight) noexcept {
    sum.x += x * weight;
    sum.y += y * weight;
    total += weight;
  }

  Point sum{0, 0};
  double total = 0;
};

struct AreaBalance {
  void AddRing(const Vertices& ring, const Point& base, bool is_shell) {
    const auto at = [&](idx_t place) {
      return Point{ring.X(place) - base.x, ring.Y(place) - base.y};
    };
    Balance own;
    const auto origin = at(0);
    auto from = origin;
    for (idx_t place = 1; place != ring.size(); ++place) {
      const auto to = at(place);
      const auto area = (from.x - origin.x) * (to.y - origin.y) -
                        (to.x - origin.x) * (from.y - origin.y);
      own.Add(origin.x + from.x + to.x, origin.y + from.y + to.y, area);
      parts += std::abs(area);
      from = to;
    }
    const double sign = (own.total > 0) == is_shell ? 1 : -1;
    balance.sum.x += sign * own.sum.x;
    balance.sum.y += sign * own.sum.y;
    balance.total += sign * own.total;
    edges += ring.size();
  }

  Balance balance;
  double parts = 0;
  size_t edges = 0;
};

class PlaneCentroid {
 public:
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    _type = shape.type;
    _shell = true;
  }

  void Part(const Vertices& vertices) noexcept {
    using enum duckdb::GeometryType;
    const auto count = vertices.size();
    if (count == 0) {
      return;
    }
    if (_type == POINT || _type == MULTIPOINT) {
      for (idx_t at = 0; at != count; ++at) {
        if (!vertices.IsEmpty(at)) {
          StartAt(vertices, at);
          AddPoint(At(vertices, at));
        }
      }
      return;
    }
    StartAt(vertices, 0);
    if (_type == POLYGON) {
      _area.AddRing(vertices, _base, _shell);
      _shell = false;
    }
    AddLine(vertices);
  }

  void End() noexcept {}

  std::optional<Point> Result() const noexcept {
    double corners = 3;
    for (const auto& balance : {_area.balance, _length, _points}) {
      if (const auto total = corners * balance.total; total != 0) {
        return Point{_base.x + balance.sum.x / total,
                     _base.y + balance.sum.y / total};
      }
      --corners;
    }
    return std::nullopt;
  }

 private:
  void StartAt(const Vertices& vertices, idx_t at) noexcept {
    if (!_has_base) {
      _base = {vertices.X(at), vertices.Y(at)};
      _has_base = true;
    }
  }

  Point At(const Vertices& vertices, idx_t at) const noexcept {
    return {vertices.X(at) - _base.x, vertices.Y(at) - _base.y};
  }

  void AddPoint(const Point& point) noexcept {
    _points.Add(point.x, point.y, 1);
  }

  void AddLine(const Vertices& vertices) noexcept {
    double length = 0;
    auto from = At(vertices, 0);
    for (idx_t at = 1; at != vertices.size(); ++at) {
      const auto to = At(vertices, at);
      const auto dx = to.x - from.x;
      const auto dy = to.y - from.y;
      const auto segment = std::sqrt(dx * dx + dy * dy);
      _length.Add(from.x + to.x, from.y + to.y, segment);
      length += segment;
      from = to;
    }
    if (length == 0) {
      AddPoint(from);
    }
  }

  AreaBalance _area;
  Balance _length;
  Balance _points;
  Point _base{0, 0};
  duckdb::GeometryType _type = duckdb::GeometryType::INVALID;
  bool _shell = true;
  bool _has_base = false;
};

class AreaSink {
 public:
  explicit AreaSink(const Point& base) noexcept : _base{base} {}

  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    using enum duckdb::GeometryType;
    only_areas &= shape.type == POLYGON || shape.type == MULTIPOLYGON;
    _is_shell = true;
  }
  void Part(const Vertices& vertices) noexcept {
    if (only_areas && vertices.size() != 0) {
      area.AddRing(vertices, _base, _is_shell);
      _is_shell = false;
    }
  }
  void End() noexcept {}

  AreaBalance area;
  bool only_areas = true;

 private:
  Point _base;
  bool _is_shell = true;
};

double HalfBend(const S2Point& from, const S2Point& to) noexcept {
  constexpr double kShort = 1e-3;
  const auto part = (to - from).Norm2() / 4;
  if (part <= kShort) {
    return part *
           (1. / 3 + part * (4. / 15 + part * (8. / 35 + part * (64. / 315))));
  }
  const auto sin = from.CrossProd(to).Norm();
  return sin == 0 ? 0 : std::atan2(sin, from.DotProd(to)) / (2 * sin) - 0.5;
}

constexpr double kNothing = 1e-15;

std::optional<S2Point> AreaMoment(const GlobeShape& shape) {
  S2Point sum{0, 0, 0};
  double doubt = 0;
  for (const auto& run : shape.Runs()) {
    if (!run.IsRing()) {
      continue;
    }
    const auto& base = shape.At(run.first);
    S2Point before{0, 0, 0};
    double farthest = 0;
    for (auto at = run.first + 1; at != run.first + run.size; ++at) {
      const auto& from = shape.At(at - 1);
      const auto& to = shape.At(at);
      const auto after = to - base;
      sum +=
        before.CrossProd(after) / 2 + from.CrossProd(to) * HalfBend(from, to);
      farthest = std::max(farthest, after.Norm2());
      before = after;
    }
    doubt += run.size * std::sqrt(farthest);
  }
  return sum.Norm() > kNothing * doubt ? std::optional{sum} : std::nullopt;
}

std::optional<S2Point> LengthMoment(const GlobeShape& shape) {
  S2Point length{0, 0, 0};
  S2Point points{0, 0, 0};
  for (const auto& run : shape.Runs()) {
    if (run.role == Role::Point) {
      for (uint32_t at = run.first; at != run.first + run.size; ++at) {
        points += shape.At(at);
      }
      continue;
    }
    S2Point along{0, 0, 0};
    for (auto at = run.first + 1; at != run.first + run.size; ++at) {
      const auto& from = shape.At(at - 1);
      const auto& to = shape.At(at);
      const auto part = (to - from).Norm2() / 4;
      if (part < 1) {
        along += (from + to) * std::sqrt(part / (1 - part));
      }
    }
    length += along;
    if (along == S2Point{0, 0, 0}) {
      points += shape.At(run.first);
    }
  }
  for (const auto& sum : {length, points}) {
    if (sum.Norm() > kNothing) {
      return sum;
    }
  }
  return std::nullopt;
}

}  // namespace

bool HoldsCentroidOnGlobe(const Box& box, const GeometryRow& area,
                          double slack) {
  AreaSink sink{box.low};
  area.Read(sink);
  const auto& [balance, parts, edges] = sink.area;
  if (!sink.only_areas || !(std::abs(balance.total) > 0)) {
    return false;
  }
  constexpr double kRadians = std::numbers::pi / 180;
  const auto size = box.high.x - box.low.x + box.high.y - box.low.y;
  const auto latitude = std::max(std::abs(box.low.y), std::abs(box.high.y));
  const auto bent = size * kRadians * (1 + std::tan(latitude * kRadians)) *
                    (2 + static_cast<double>(edges) / 8);
  const auto corners = 3 * balance.total;
  return bent * size * parts / std::abs(balance.total) <= slack &&
         box.Covers(Point{box.low.x + balance.sum.x / corners,
                          box.low.y + balance.sum.y / corners});
}

std::optional<Point> CentroidOnPlane(const GeometryRow& row) {
  PlaneCentroid centroid;
  row.Read(centroid);
  return centroid.Result();
}

std::optional<Point> CentroidOnPlane(const PlaneShape& shape) {
  using enum duckdb::GeometryType;
  PlaneCentroid centroid;
  for (const auto& run : shape.Runs()) {
    if (run.role != Role::Hole) {
      const auto type = run.role == Role::Point  ? MULTIPOINT
                        : run.role == Role::Line ? LINESTRING
                                                 : POLYGON;
      centroid.Begin({type, duckdb::VertexType::XY}, 1);
    }
    centroid.Part(
      {shape.Xs() + run.first, shape.Ys() + run.first, run.size});
  }
  return centroid.Result();
}

std::optional<Point> CentroidOnGlobe(const GlobeShape& shape) {
  if (shape.IsEmpty()) {
    return std::nullopt;
  }
  if (shape.IsPoint()) {
    return shape.DegreesAt(0);
  }
  auto moment = AreaMoment(shape);
  if (!moment) {
    moment = LengthMoment(shape);
  }
  return moment ? DegreesOf(moment->Normalize()) : shape.DegreesAt(0);
}

}  // namespace irs::geo
