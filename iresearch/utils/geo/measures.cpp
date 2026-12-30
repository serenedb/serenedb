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

#include "iresearch/utils/geo/measures.hpp"

#include <array>
#include <cmath>
#include <numbers>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/sphere.hpp"

namespace irs::geo {
namespace {

using duckdb::idx_t;

template<typename Term>
IRS_FORCE_INLINE double SumOf(idx_t count, Term&& term) noexcept {
  constexpr idx_t kLanes = 4;
  const auto whole = count - count % kLanes;
  double first = 0;
  double second = 0;
  double third = 0;
  double fourth = 0;
  for (idx_t at = 0; at != whole; at += kLanes) {
    first += term(at);
    second += term(at + 1);
    third += term(at + 2);
    fourth += term(at + 3);
  }
  if (whole != count) {
    first += term(whole);
  }
  if (whole + 1 < count) {
    second += term(whole + 1);
  }
  if (whole + 2 < count) {
    third += term(whole + 2);
  }
  return (first + second) + (third + fourth);
}

template<typename Function>
IRS_FORCE_INLINE double WithXY(const Vertices& vertices,
                               Function&& function) noexcept {
  if (vertices.Stride() == sizeof(double)) {
    const auto* xs = vertices.Column(0);
    const auto* ys = vertices.Column(1);
    return function([&](idx_t vertex) { return xs[vertex]; },
                    [&](idx_t vertex) { return ys[vertex]; });
  }
  return function([&](idx_t vertex) { return vertices.X(vertex); },
                  [&](idx_t vertex) { return vertices.Y(vertex); });
}

template<typename X, typename Y>
IRS_FORCE_INLINE double AreaOfRing(idx_t size, X x, Y y) noexcept {
  SDB_ASSERT(size > 1);
  const auto origin = x(0);
  const auto twice = SumOf(size - 2, [&](idx_t at) {
    return (x(at + 1) - origin) * (y(at + 2) - y(at));
  });
  return twice / 2;
}

template<typename X, typename Y>
IRS_FORCE_INLINE double LengthOfLine(idx_t size, X x, Y y) noexcept {
  if (size < 2) {
    return 0;
  }
  return SumOf(size - 1, [&](idx_t at) {
    const auto dx = x(at + 1) - x(at);
    const auto dy = y(at + 1) - y(at);
    return std::sqrt(dx * dx + dy * dy);
  });
}

}  // namespace

double RingArea(const Vertices& ring) noexcept {
  return std::abs(SignedRingArea(ring));
}

double SignedRingArea(const Vertices& ring) noexcept {
  return WithXY(ring,
                [&](auto x, auto y) { return AreaOfRing(ring.size(), x, y); });
}

namespace {

struct Plane {
  static double LengthOf(const Vertices& line) noexcept {
    return WithXY(
      line, [&](auto x, auto y) { return LengthOfLine(line.size(), x, y); });
  }

  static double AreaOf(const Vertices& ring) noexcept { return RingArea(ring); }
};

struct Space : Plane {
  static double LengthOf(const Vertices& line) noexcept {
    if (!line.Has(2)) {
      return Plane::LengthOf(line);
    }
    double length = 0;
    for (idx_t at = 1; at < line.size(); ++at) {
      const auto dx = line.X(at) - line.X(at - 1);
      const auto dy = line.Y(at) - line.Y(at - 1);
      const auto dz = line.At(2, at) - line.At(2, at - 1);
      length += std::sqrt(dx * dx + dy * dy + dz * dz);
    }
    return length;
  }
};

class Surface {
 public:
  explicit Surface(double whole) noexcept : _whole{whole} {}

  void Add(double area, double from, double to, double eastward) noexcept {
    AddExactly(area);
    if (eastward > 0) {
      _crossed ^= (from < 0 && to >= 0) || (from > 0 && to == 0);
    } else if (eastward < 0) {
      _crossed ^= from >= 0 && to < 0;
    }
  }

  double SmallerSide() const noexcept {
    const auto area = std::remainder(_sum, _whole) + _error;
    return std::abs(_crossed ? std::abs(area) - _whole / 2 : area);
  }

 private:
  void AddExactly(double term) noexcept {
    const auto sum = _sum + term;
    _error += std::abs(_sum) >= std::abs(term) ? (_sum - sum) + term
                                               : (term - sum) + _sum;
    _sum = sum;
  }

  double _whole;
  double _sum = 0;
  double _error = 0;
  bool _crossed = false;
};

struct Strip {
  double area;
  double eastward;
};

class SpheroidSurface {
 public:
  explicit SpheroidSurface(const Spheroid& spheroid) noexcept
    : _spheroid{spheroid} {}

  Spheroid::Position At(double longitude, double latitude) const noexcept {
    return _spheroid.At(longitude, latitude);
  }

  Strip Under(const Spheroid::Position& from,
              const Spheroid::Position& to) const noexcept {
    const auto edge = _spheroid.Connect(from, to, /*with_area=*/true);
    return {edge.area, edge.eastward};
  }

 private:
  const Spheroid& _spheroid;
};

class AuthalicSphere {
 public:
  struct Position {
    double longitude;
    Direction height;
  };

  explicit AuthalicSphere(const Spheroid& spheroid) noexcept
    : _squared_radius{spheroid.Surface() / (4 * std::numbers::pi)} {
    const auto f = spheroid.Flattening();
    const auto e2 = f * (2 - f);
    const auto e4 = e2 * e2;
    const auto e6 = e4 * e2;
    _twice = -(e2 / 3 + e4 * 31 / 180 + e6 * 59 / 560);
    _four_times = e4 * 17 / 360 + e6 * 61 / 1260;
    _six_times = -(e6 * 383 / 45360);
  }

  Position At(double longitude, double latitude) const noexcept {
    const auto [sin, cos] = Direction::OfDegrees(latitude);
    const auto sin2 = 2 * sin * cos;
    const auto cos2 = cos * cos - sin * sin;
    const auto sin4 = 2 * sin2 * cos2;
    const auto sin6 = sin2 * (3 - 4 * sin2 * sin2);
    const auto shift = _twice * sin2 + _four_times * sin4 + _six_times * sin6;
    const auto squared = shift * shift;
    const auto sin_shift = shift * (1 - squared / 6 * (1 - squared / 20));
    const auto cos_shift = 1 - squared / 2 * (1 - squared / 12);
    return {
      longitude,
      {sin * cos_shift + cos * sin_shift, cos * cos_shift - sin * sin_shift}};
  }

  Strip Under(const Position& from, const Position& to) const noexcept {
    const auto turn = ShorterTurn(from.longitude, to.longitude);
    return {
      AreaToEquator(HalfTurn(turn), from.height, to.height) * _squared_radius,
      turn};
  }

 private:
  double _squared_radius;
  double _twice;
  double _four_times;
  double _six_times;
};

template<typename Globe, typename Ground>
class OnGlobe {
 public:
  OnGlobe(const Globe& globe, const Ground& ground, double surface,
          bool with_heights = true) noexcept
    : _globe{globe},
      _ground{ground},
      _surface{surface},
      _with_heights{with_heights} {}

  double LengthOf(const Vertices& line) const noexcept {
    double length = 0;
    const bool has_heights = _with_heights && line.Has(2);
    ForEachEdge(_globe, line, [&](idx_t at, const auto& from, const auto& to) {
      const auto distance = _globe.Distance(from, to);
      const auto height =
        has_heights ? line.At(2, at) - line.At(2, at - 1) : 0.0;
      length += height == 0 ? distance : std::hypot(distance, height);
    });
    return length;
  }

  double AreaOf(const Vertices& ring) const noexcept {
    Surface surface{_surface};
    ForEachEdge(_ground, ring, [&](idx_t at, const auto& from, const auto& to) {
      const auto strip = _ground.Under(from, to);
      surface.Add(strip.area, ring.X(at - 1), ring.X(at), strip.eastward);
    });
    return surface.SmallerSide();
  }

 private:
  template<typename On, typename OnEdge>
  static void ForEachEdge(const On& on, const Vertices& line,
                          OnEdge&& on_edge) noexcept {
    if (line.size() < 2) {
      return;
    }
    auto from = on.At(line.X(0), line.Y(0));
    for (idx_t at = 1; at != line.size(); ++at) {
      const auto to = on.At(line.X(at), line.Y(at));
      on_edge(at, from, to);
      from = to;
    }
  }

  const Globe& _globe;
  const Ground& _ground;
  double _surface;
  bool _with_heights;
};

template<typename Of>
class MeasureSink {
 public:
  MeasureSink(Measure measure, const Of& of) noexcept
    : _of{of}, _measure{measure} {}

  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    using enum duckdb::GeometryType;
    _counts = _measure == Measure::Length
                ? shape.type == LINESTRING || shape.type == MULTILINESTRING
                : shape.type == POLYGON;
    _shell = true;
  }

  void Part(const Vertices& line) noexcept {
    if (!_counts) {
      return;
    }
    if (_measure != Measure::Area) {
      _total += _of.LengthOf(line);
      return;
    }
    const auto area = _of.AreaOf(line);
    _total += _shell ? area : -area;
    _shell = false;
  }

  void End() noexcept {}

  double Total() const noexcept { return _total; }

 private:
  const Of& _of;
  double _total = 0;
  Measure _measure;
  bool _counts = false;
  bool _shell = false;
};

template<typename Of>
double MeasureRow(Measure measure, const Of& of, const GeometryRow& row) {
  MeasureSink<Of> sink{measure, of};
  row.Read(sink);
  return sink.Total();
}

template<typename Of>
void MeasureRows(Measure measure, const Of& of, const duckdb::Vector& rows,
                 idx_t count, duckdb::Vector& result) {
  Evaluate<double, GeometryRow>(
    {&rows, 1}, count, result,
    [&](const GeometryRow& row) { return MeasureRow(measure, of, row); });
}

template<bool kHasHoles, typename OfLine>
void SumOverLines(const LineColumns& columns, idx_t count,
                  duckdb::Vector& result, OfLine&& of_line) {
  const auto of = [&](const duckdb::list_entry_t& line) {
    const auto* xs = columns.xs + line.offset;
    const auto* ys = columns.ys + line.offset;
    return of_line(
      line.length, [xs](idx_t at) { return xs[at]; },
      [ys](idx_t at) { return ys[at]; });
  };
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  ResultColumn<double> out{result};
  for (idx_t row = 0; row != count; ++row) {
    const auto at = columns.rows.sel->get_index(row);
    if (!columns.rows.validity.RowIsValid(at)) {
      out.SetNull(row);
      continue;
    }
    const auto& parts = columns.parts[at];
    if (!columns.lines) {
      out.Set(row, of(parts));
      continue;
    }
    const auto* lines = columns.lines + parts.offset;
    double total = 0;
    for (idx_t line = 0; line != parts.length; ++line) {
      const auto own = of(lines[line]);
      total += kHasHoles && line != 0 ? -own : own;
    }
    out.Set(row, total);
  }
  duckdb::FlatVector::SetSize(result, count);
}

}  // namespace

void MeasureOnPlane(Measure measure, const duckdb::Vector& rows, idx_t count,
                    duckdb::Vector& result) {
  const GeometryRows shapes{rows};
  const auto lines = shapes.Lines();
  const bool are_areas = lines && lines->type == duckdb::GeometryType::POLYGON;
  if (!lines || are_areas != (measure != Measure::Length)) {
    MeasureRows(measure, Plane{}, rows, count, result);
  } else if (measure == Measure::Area) {
    SumOverLines</*kHasHoles=*/true>(*lines, count, result,
                                     [](idx_t size, auto x, auto y) {
                                       return std::abs(AreaOfRing(size, x, y));
                                     });
  } else {
    SumOverLines</*kHasHoles=*/false>(
      *lines, count, result,
      [](idx_t size, auto x, auto y) { return LengthOfLine(size, x, y); });
  }
}

void MeasureInSpace(Measure measure, const duckdb::Vector& rows, idx_t count,
                    duckdb::Vector& result) {
  MeasureRows(measure, Space{}, rows, count, result);
}

void MeasureOnGlobe(Measure measure, const Spheroid& spheroid,
                    std::span<const duckdb::Vector> args, idx_t count,
                    duckdb::Vector& result) {
  const Sphere sphere{spheroid.MeanRadius()};
  const SpheroidSurface spheroid_ground{spheroid};
  const AuthalicSphere sphere_ground{spheroid};
  const OnGlobe on_spheroid{spheroid, spheroid_ground, spheroid.Surface()};
  const OnGlobe on_sphere{sphere, sphere_ground, spheroid.Surface()};
  Evaluate<double, GeometryRow, bool>(
    args, count, result, [&](const GeometryRow& row, bool use_spheroid) {
      return use_spheroid ? MeasureRow(measure, on_spheroid, row)
                          : MeasureRow(measure, on_sphere, row);
    });
}

double LengthOnSpheroid(const GeometryRow& row, const Spheroid& spheroid,
                        bool with_heights) {
  const SpheroidSurface ground{spheroid};
  const OnGlobe on_spheroid{spheroid, ground, spheroid.Surface(), with_heights};
  return MeasureRow(Measure::Length, on_spheroid, row) +
         MeasureRow(Measure::Perimeter, on_spheroid, row);
}

}  // namespace irs::geo
