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

#include <array>
#include <cmath>
#include <optional>
#include <string_view>

namespace irs::geo {

struct Direction {
  static Direction OfDegrees(double degrees) noexcept;

  double Degrees() const noexcept;

  double sin;
  double cos;
};

class Spheroid {
 public:
  static constexpr int kOrder = 6;
  using Series = std::array<double, kOrder + 1>;

  struct Position {
    double longitude;
    double latitude;
    Direction reduced;
    double stretch;
  };

  struct Geodesic {
    double length;
    Direction start;
    Direction end;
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

  Position At(double longitude, double latitude) const noexcept;

  Geodesic Connect(const Position& from, const Position& to,
                   bool with_area) const noexcept;

  double Distance(const Position& from, const Position& to) const noexcept {
    return Connect(from, to, /*with_area=*/false).length;
  }

  friend bool operator==(const Spheroid& left, const Spheroid& right) noexcept {
    return left._a == right._a && left._f == right._f;
  }

 private:
  friend class GeodesicLine;

  struct Ends {
    Direction first;
    double first_stretch;
    Direction second;
    double second_stretch;
    double longitude;
    Direction turn;
  };

  struct Guess {
    Direction first;
    Direction second;
    double arc;
    double stretch;
  };

  struct Arc {
    Direction second;
    Direction from;
    Direction to;
    double length;
    double expansion;
    double excess;
    double miss;
  };

  double A3(double expansion) const noexcept;
  void C3(double expansion, Series& series) const noexcept;
  void C4(double expansion, Series& series) const noexcept;
  double ReducedLength(const Ends& ends, const Arc& arc) const noexcept;
  Guess Start(const Ends& ends) const noexcept;
  Arc Follow(const Ends& ends, Direction first) const noexcept;
  double Slope(const Ends& ends, const Arc& arc) const noexcept;
  Arc Solve(const Ends& ends, Direction& first) const noexcept;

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
    Direction azimuth;
  };

  struct Spread {
    double reduced_length;
    double scale;
  };

  GeodesicLine(const Spheroid& spheroid, const Spheroid::Position& from,
               Direction azimuth) noexcept;

  Stop At(double distance) const noexcept;
  Spread SpreadAt(double distance) const noexcept;

 private:
  struct Reached {
    double arc;
    Direction to;
  };

  Reached Reach(double distance) const noexcept;

  double _b;
  double _f;
  double _f1;
  double _longitude;
  Direction _equator;
  Direction _from;
  Direction _from_longitude;
  Direction _tau;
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
