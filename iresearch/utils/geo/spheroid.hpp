////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2008-2026 Charles Karney
///
/// Ported from GeographicLib, licensed under the MIT License, the text of which
/// is in resources/licenses/geographiclib/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <optional>
#include <span>
#include <string_view>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

struct GreatArc {
  IRS_FORCE_INLINE GreatArc(const Turn& from, const Turn& to,
                            double radians) noexcept {
    const Turn turn{radians};
    const bool is_lower = std::abs(from.sin) < std::abs(to.sin);
    const Turn high{is_lower ? to.sin : from.sin, is_lower ? to.cos : from.cos};
    const Turn low{is_lower ? from.sin : to.sin, is_lower ? from.cos : to.cos};
    const auto aside = low.cos * turn.sin;
    const auto up = high.cos * low.sin - high.sin * low.cos * turn.cos;
    across = high.cos * aside;
    along = high.cos * low.cos * turn.cos;
    angle = {std::sqrt(aside * aside + up * up), high.sin * low.sin + along};
    length = Arctangent(angle.sin, angle.cos);
  }

  Turn angle;
  double length;
  double across;
  double along;
};

class Spheroid {
 public:
  static constexpr int kOrder = 6;
  static constexpr double kTiny = 0x1p-511;
  using Series = std::array<double, kOrder + 1>;

  struct Position {
    double longitude;
    double latitude;
    Turn reduced;
    double stretch;
  };

  struct Geodesic {
    double length;
    Turn start;
    Turn end;
    double area;
    double eastward;
  };

  Spheroid(double equatorial_radius, double flattening) noexcept;

  static const Spheroid& Wgs84();
  static std::optional<Spheroid> Read(std::string_view text);

  double EquatorialRadius() const noexcept { return _a; }
  double Flattening() const noexcept { return _f; }
  double MeanRadius() const noexcept { return (2 * _a + _b) / 3; }
  double Surface() const noexcept;

  IRS_FORCE_INLINE Position At(double longitude,
                               double latitude) const noexcept {
    constexpr double kNearZero = 1.0 / 16;
    const auto size = std::abs(latitude);
    const auto rest = kNearZero - size;
    const auto rounded =
      std::copysign(rest > 0 ? kNearZero - rest : size, latitude);
    const auto [sin, cos] = Turn::OfDegrees(rounded);
    const auto up = sin * _f1;
    const auto per = 1 / std::sqrt(up * up + cos * cos);
    const Turn reduced{up * per, std::max(kTiny, cos * per)};
    return {longitude, rounded, reduced,
            std::sqrt(1 + _ep2 * reduced.sin * reduced.sin)};
  }

  Geodesic Connect(const Position& from, const Position& to,
                   bool with_area) const noexcept;

  double Distance(const Position& from, const Position& to) const noexcept;
  void Distances(std::span<const Point> from, std::span<const Point> to,
                 double* lengths) const noexcept;
  void Lengths(const double* xs, const double* ys, size_t edges,
               double* lengths) const noexcept;

  double SecondEccentricity2() const noexcept { return _ep2; }
  double A3(double expansion) const noexcept;
  void C3(double expansion, Series& series) const noexcept;

  friend bool operator==(const Spheroid& left, const Spheroid& right) noexcept {
    return left._a == right._a && left._f == right._f;
  }

 private:
  static constexpr size_t kAtOnce = 64;

  struct Places;

  struct Ends {
    Turn first;
    double first_stretch;
    Turn second;
    double second_stretch;
    double longitude;
    Turn turn;
  };

  struct Guess {
    Turn first;
    Turn second;
    double arc;
    double stretch;
  };

  struct Arc {
    Turn second;
    Turn from;
    Turn to;
    double length;
    double expansion;
    double excess;
    double miss;
  };

  struct Estimate {
    double length;
    double doubt;
  };

  struct Chord {
    double length;
    bool is_short;
  };

  Chord Across(const Position& from, const Position& to,
               double degrees) const noexcept;

  Estimate Estimated(const Turn& from, const Turn& to,
                     double turn) const noexcept;
  template<typename FromAt, typename ToAt>
  void Measure(size_t count, const FromAt& from_at, const ToAt& to_at,
               double* lengths) const noexcept;
  void C4(double expansion, Series& series) const noexcept;
  double ReducedLength(const Ends& ends, const Arc& arc) const noexcept;
  Guess Start(const Ends& ends) const noexcept;
  Arc Follow(const Ends& ends, Turn first) const noexcept;
  double Slope(const Ends& ends, const Arc& arc) const noexcept;
  Arc Solve(const Ends& ends, Turn& first) const noexcept;

  double _a;
  double _f;
  double _f1;
  double _e2;
  double _ep2;
  double _n;
  double _b;
  double _c2;
  double _short_arc;
  std::array<double, kOrder> _a3;
  std::array<double, kOrder*(kOrder - 1) / 2> _c3;
  std::array<double, kOrder*(kOrder + 1) / 2> _c4;
};

class GeodesicLine {
 public:
  struct Stop {
    double longitude;
    double latitude;
    Turn azimuth;
  };

  struct Spread {
    double reduced_length;
    double scale;
  };

  GeodesicLine(const Spheroid& spheroid, const Spheroid::Position& from,
               Turn azimuth) noexcept;

  Stop At(double distance) const noexcept;
  Spread SpreadAt(double distance) const noexcept;

 private:
  struct Reached {
    double arc;
    Turn to;
  };

  Reached Reach(double distance) const noexcept;

  double _b;
  double _f;
  double _f1;
  double _longitude;
  Turn _equator;
  Turn _from;
  Turn _from_longitude;
  Turn _tau;
  double _k2;
  double _a1;
  double _a3;
  double _b1;
  double _b3;
  Spheroid::Series _c1;
  Spheroid::Series _c1p;
  Spheroid::Series _c3;
};

}  // namespace irs::geo
