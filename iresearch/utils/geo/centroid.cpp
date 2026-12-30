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

#include <cmath>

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
      AddRing(vertices);
      _shell = false;
    }
    AddLine(vertices);
  }

  void End() noexcept {}

  std::optional<Point> Result() const noexcept {
    double corners = 3;
    for (const auto& balance : {_area, _length, _points}) {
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

  void AddRing(const Vertices& vertices) noexcept {
    Balance ring;
    const auto origin = At(vertices, 0);
    auto from = origin;
    for (idx_t at = 1; at != vertices.size(); ++at) {
      const auto to = At(vertices, at);
      const auto area = (from.x - origin.x) * (to.y - origin.y) -
                        (to.x - origin.x) * (from.y - origin.y);
      ring.Add(origin.x + from.x + to.x, origin.y + from.y + to.y, area);
      from = to;
    }
    const double sign = (ring.total > 0) == _shell ? 1 : -1;
    _area.sum.x += sign * ring.sum.x;
    _area.sum.y += sign * ring.sum.y;
    _area.total += sign * ring.total;
  }

  Balance _area;
  Balance _length;
  Balance _points;
  Point _base{0, 0};
  duckdb::GeometryType _type = duckdb::GeometryType::INVALID;
  bool _shell = true;
  bool _has_base = false;
};

}  // namespace

std::optional<Point> CentroidOnPlane(const GeometryRow& row) {
  PlaneCentroid centroid;
  row.Read(centroid);
  return centroid.Result();
}

std::optional<Point> CentroidOnGlobe(const GlobeShape& shape) {
  if (shape.IsEmpty()) {
    return std::nullopt;
  }
  S2Point area{0, 0, 0};
  S2Point length{0, 0, 0};
  S2Point points{0, 0, 0};
  for (const auto& run : shape.Runs()) {
    if (run.role == Role::Point) {
      for (uint32_t at = run.first; at != run.first + run.size; ++at) {
        points += shape.At(at);
      }
      continue;
    }
    S2Point around{0, 0, 0};
    S2Point along{0, 0, 0};
    for (auto at = run.first + 1; at != run.first + run.size; ++at) {
      const auto& from = shape.At(at - 1);
      const auto& to = shape.At(at);
      const auto normal = from.CrossProd(to);
      const auto sin = normal.Norm();
      const auto cos = from.DotProd(to);
      if (sin == 0) {
        continue;
      }
      const auto turn = std::atan2(sin, cos);
      around += normal * (turn / (2 * sin));
      along += (from + to) * (sin / (1 + cos));
    }
    if (run.IsRing()) {
      area += around;
    }
    length += along;
    if (along == S2Point{0, 0, 0}) {
      points += shape.At(run.first);
    }
  }
  constexpr double kNothing = 1e-15;
  for (const auto& sum : {area, length, points}) {
    if (sum.Norm() > kNothing) {
      return DegreesOf(sum.Normalize());
    }
  }
  return shape.DegreesAt(0);
}

}  // namespace irs::geo
