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

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <numbers>
#include <optional>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/precise.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/constant.hpp"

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
IRS_FORCE_INLINE auto WithXY(const Vertices& vertices,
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
    if (line.size() < 2) {
      return 0;
    }
    const auto edges = line.size() - 1;
    const auto sum = [&](auto x, auto y, auto z) IRS_FORCE_INLINE {
      return SumOf(edges, [&](idx_t at) {
        const auto dx = x(at + 1) - x(at);
        const auto dy = y(at + 1) - y(at);
        const auto dz = z(at + 1) - z(at);
        return std::sqrt(dx * dx + dy * dy + dz * dz);
      });
    };
    return WithXY(line, [&](auto x, auto y) IRS_FORCE_INLINE {
      if (line.Stride() == sizeof(double)) {
        const auto* const zs = line.Column(2);
        return sum(x, y, [&](idx_t at) { return zs[at]; });
      }
      return sum(x, y, [&](idx_t at) { return line.At(2, at); });
    });
  }
};

class Surface {
 public:
  explicit Surface(double whole) noexcept : _whole{whole} {}

  void Add(double area, double from, double to, double eastward) noexcept {
    const auto sum = Precise::Sum(_sum, area);
    _sum = sum.high;
    _error += sum.low;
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
  double _whole;
  double _sum = 0;
  double _error = 0;
  bool _crossed = false;
};

class SpheroidSurface {
 public:
  struct Place {
    double sin;
    double parallel;
    double stretch;
    double strip;
  };

  explicit SpheroidSurface(const Spheroid& spheroid) noexcept
    : _spheroid{spheroid} {
    const auto equatorial = spheroid.EquatorialRadius();
    const auto polar = equatorial * (1 - spheroid.Flattening());
    _radius = equatorial;
    _e2 = spheroid.Flattening() * (2 - spheroid.Flattening());
    _up = equatorial * (1 - _e2);
    _strip = polar * polar / 2;
    _near = _e2 < kMostSquared ? kNear : 0;
  }

  IRS_FORCE_INLINE Place At(double latitude) const noexcept {
    const auto [sin, cos] = Turn::OfDegrees(latitude);
    const auto squared = _e2 * sin * sin;
    const auto stretch = 1 / std::sqrt(1 - squared);
    constexpr std::array kTerms = {1.0,      1.0 / 3,  1.0 / 5,
                                   1.0 / 7,  1.0 / 9,  1.0 / 11,
                                   1.0 / 13, 1.0 / 15, 1.0 / 17};
    return {
      .sin = sin,
      .parallel = _radius * cos * stretch,
      .stretch = stretch,
      .strip = _strip * sin * (stretch * stretch + Polynomial(squared, kTerms)),
    };
  }

  IRS_FORCE_INLINE double Under(const Place& from, const Place& to,
                                double turn) const noexcept {
    const auto angle = turn * kRadian;
    const auto east = (from.parallel + to.parallel) / 2 * angle;
    const auto out = to.parallel - from.parallel;
    const auto up = _up * (to.sin * to.stretch - from.sin * from.stretch);
    const auto east2 = east * east;
    const auto north2 = out * out + up * up;
    const auto near = _near * std::min(from.parallel, to.parallel);
    const auto bulge = (from.sin + to.sin) / 24 * (east2 + 3 * north2);
    return east2 + north2 <= near * near
             ? angle * ((from.strip + to.strip) / 2 + bulge)
             : std::numeric_limits<double>::quiet_NaN();
  }

  double UnderLong(const Point& from, const Point& to) const noexcept {
    return _spheroid
      .Connect(_spheroid.At(from.x, from.y), _spheroid.At(to.x, to.y),
               /*with_area=*/true)
      .area;
  }

 private:
  static constexpr double kNear = 1e-3;
  static constexpr double kMostSquared = 0.02;

  const Spheroid& _spheroid;
  double _radius;
  double _e2;
  double _up;
  double _strip;
  double _near;
};

class AuthalicSphere {
 public:
  using Place = Turn;

  explicit AuthalicSphere(const Spheroid& spheroid) noexcept
    : _squared_radius{spheroid.Surface() / (4 * std::numbers::pi)},
      _to_authalic{LatitudeSeries::Way::GeographicToAuthalic,
                   spheroid.Flattening()} {}

  IRS_FORCE_INLINE Place At(double latitude) const noexcept {
    const auto at = Turn::OfDegrees(latitude);
    const auto shift = _to_authalic.At(at);
    const auto squared = shift * shift;
    const auto sin_shift = shift * (1 - squared / 6 * (1 - squared / 20));
    const auto cos_shift = 1 - squared / 2 * (1 - squared / 12);
    return {at.sin * cos_shift + at.cos * sin_shift,
            at.cos * cos_shift - at.sin * sin_shift};
  }

  IRS_FORCE_INLINE double Under(const Place& from, const Place& to,
                                double turn) const noexcept {
    return AreaToEquator(turn, from, to) * _squared_radius;
  }

 private:
  double _squared_radius;
  LatitudeSeries _to_authalic;
};

template<typename Ground>
double AreaOnGround(const Ground& ground, const Vertices& ring,
                    double whole) noexcept {
  constexpr idx_t kAtOnce = 64;
  std::array<double, kAtOnce + 1> longitudes;
  std::array<typename Ground::Place, kAtOnce + 1> places;
  std::array<double, kAtOnce> turns;
  std::array<double, kAtOnce> areas;
  const auto surface = ground;
  Surface sum{whole};
  for (idx_t begin = 0; begin + 1 < ring.size(); begin += kAtOnce) {
    const auto edges = std::min(kAtOnce, ring.size() - 1 - begin);
    WithXY(ring, [&](auto x, auto y) IRS_FORCE_INLINE {
      for (idx_t at = 0; at != edges + 1; ++at) {
        longitudes[at] = x(begin + at);
        places[at] = surface.At(y(begin + at));
      }
    });
    for (idx_t at = 0; at != edges; ++at) {
      turns[at] = ShorterTurn(longitudes[at], longitudes[at + 1]);
      areas[at] = surface.Under(places[at], places[at + 1], turns[at]);
    }
    for (idx_t at = 0; at != edges; ++at) {
      if constexpr (requires { ground.UnderLong({}, {}); }) {
        if (const auto vertex = begin + at; std::isnan(areas[at])) {
          areas[at] =
            ground.UnderLong({ring.X(vertex), ring.Y(vertex)},
                             {ring.X(vertex + 1), ring.Y(vertex + 1)});
        }
      }
      sum.Add(areas[at], longitudes[at], longitudes[at + 1], turns[at]);
    }
  }
  return sum.SmallerSide();
}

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
    constexpr idx_t kAtOnce = 64;
    std::array<double, kAtOnce + 1> xs;
    std::array<double, kAtOnce + 1> ys;
    std::array<double, kAtOnce> lengths;
    const bool has_heights = _with_heights && line.Has(2);
    double length = 0;
    for (idx_t begin = 0; begin + 1 < line.size(); begin += kAtOnce) {
      const auto edges = std::min(kAtOnce, line.size() - 1 - begin);
      WithXY(line, [&](auto x, auto y) IRS_FORCE_INLINE {
        for (idx_t at = 0; at != edges + 1; ++at) {
          xs[at] = x(begin + at);
          ys[at] = y(begin + at);
        }
      });
      _globe.Lengths(xs.data(), ys.data(), edges, lengths.data());
      if (has_heights) {
        for (idx_t at = 0; at != edges; ++at) {
          const auto climb =
            line.At(2, begin + at + 1) - line.At(2, begin + at);
          lengths[at] =
            climb == 0 ? lengths[at] : std::hypot(lengths[at], climb);
        }
      }
      length += SumOf(edges, [&](idx_t at) { return lengths[at]; });
    }
    return length;
  }

  double AreaOf(const Vertices& ring) const noexcept {
    return AreaOnGround(_ground, ring, _surface);
  }

 private:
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
    const bool is_line =
      shape.type == LINESTRING || shape.type == MULTILINESTRING;
    _counts = _measure == Measure::Length    ? is_line
              : _measure == Measure::Outline ? is_line || shape.type == POLYGON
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
                  duckdb::Vector& result, OfLine&& of) {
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

template<typename OfLine>
auto WithCoordinates(const LineColumns& columns, OfLine&& of_line) {
  return [&columns, of_line](const duckdb::list_entry_t& line) {
    const auto* xs = columns.xs + line.offset;
    const auto* ys = columns.ys + line.offset;
    return of_line(
      line.length, [xs](idx_t at) { return xs[at]; },
      [ys](idx_t at) { return ys[at]; });
  };
}

struct Stretch {
  uint64_t begin = std::numeric_limits<uint64_t>::max();
  uint64_t end = 0;
  uint64_t used = 0;
};

Stretch VerticesOf(const LineColumns& columns, idx_t count) noexcept {
  Stretch stretch;
  const auto add = [&](const duckdb::list_entry_t& line) {
    if (line.length != 0) {
      stretch.begin = std::min(stretch.begin, line.offset);
      stretch.end = std::max(stretch.end, line.offset + line.length);
      stretch.used += line.length;
    }
  };
  for (idx_t row = 0; row != count; ++row) {
    const auto at = columns.rows.sel->get_index(row);
    if (!columns.rows.validity.RowIsValid(at)) {
      continue;
    }
    const auto& parts = columns.parts[at];
    if (!columns.lines) {
      add(parts);
      continue;
    }
    for (idx_t line = 0; line != parts.length; ++line) {
      add(columns.lines[parts.offset + line]);
    }
  }
  return stretch;
}

template<typename Globe>
bool SumLengths(const Globe& globe, const LineColumns& columns, idx_t count,
                duckdb::Vector& result) {
  constexpr uint64_t kMostUnused = 2;
  const auto [begin, end, used] = VerticesOf(columns, count);
  if (used == 0 || end - begin > kMostUnused * used) {
    return false;
  }
  ScratchVector<double> lengths(end - begin);
  globe.Lengths(columns.xs + begin, columns.ys + begin, end - begin - 1,
                lengths.data());
  SumOverLines</*kHasHoles=*/false>(
    columns, count, result, [&](const duckdb::list_entry_t& line) {
      const auto* own = lengths.data() + (line.offset - begin);
      return line.length < 2
               ? 0
               : SumOf(line.length - 1, [&](idx_t at) { return own[at]; });
    });
  return true;
}

std::optional<bool> ConstantOf(std::span<const duckdb::Vector> args) {
  const auto& flag = args[1];
  if (flag.GetVectorType() != duckdb::VectorType::CONSTANT_VECTOR ||
      duckdb::ConstantVector::IsNull(flag)) {
    return std::nullopt;
  }
  return *duckdb::ConstantVector::GetData<bool>(flag);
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
    SumOverLines</*kHasHoles=*/true>(
      *lines, count, result,
      WithCoordinates(*lines, [](idx_t size, auto x, auto y) {
        return std::abs(AreaOfRing(size, x, y));
      }));
  } else {
    SumOverLines</*kHasHoles=*/false>(
      *lines, count, result,
      WithCoordinates(*lines, [](idx_t size, auto x, auto y) {
        return LengthOfLine(size, x, y);
      }));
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
  if (const auto use_spheroid = ConstantOf(args);
      measure == Measure::Length && use_spheroid) {
    const GeometryRows rows{args[0]};
    const auto lines = rows.Lines();
    if (lines && lines->type != duckdb::GeometryType::POLYGON &&
        !lines->has_heights &&
        (*use_spheroid ? SumLengths(spheroid, *lines, count, result)
                       : SumLengths(sphere, *lines, count, result))) {
      return;
    }
  }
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
  return MeasureRow(Measure::Outline, on_spheroid, row);
}

}  // namespace irs::geo
