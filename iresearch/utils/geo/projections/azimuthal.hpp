////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 1995-2003 Gerald Evenden
/// Copyright 2000-2026 Frank Warmerdam, Even Rouault and the authors of PROJ
///
/// Ported from PROJ, licensed under the MIT License, the text of which is in
/// resources/licenses/proj/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <cmath>
#include <numbers>

#include "iresearch/utils/geo/projection_spec.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"
#include "iresearch/utils/geo/spheroid.hpp"

namespace irs::geo {

inline constexpr double kCentre = 1e-10;

inline double SideOfPole(double latitude) noexcept {
  return std::abs(latitude) == 90 ? std::copysign(1.0, latitude) : 0;
}

struct Sighting {
  double cos;
  double x;
  double y;

  static Sighting Of(const Turn& origin, double turn, double latitude) noexcept;

  static Place Back(const Turn& origin, double x, double y, double radius,
                    const Turn& angle) noexcept {
    return {
      std::atan2(x * angle.sin,
                 radius * origin.cos * angle.cos - y * origin.sin * angle.sin),
      Arcsine(angle.cos * origin.sin + y * angle.sin * origin.cos / radius)};
  }
};

inline Sighting Sighting::Of(const Turn& origin, double turn,
                             double latitude) noexcept {
  const Turn at{latitude};
  const Turn across{turn};
  return {origin.sin * at.sin + origin.cos * at.cos * across.cos,
          at.cos * across.sin,
          origin.cos * at.sin - origin.sin * at.cos * across.cos};
}

inline Turn OriginOf(const ProjectionSpec& spec) noexcept {
  const auto side = SideOfPole(spec.latitude);
  return side != 0 ? Turn{side, 0} : Turn{spec.latitude * kRadian};
}

class LambertAzimuthal {
 public:
  explicit LambertAzimuthal(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _side{SideOfPole(spec.latitude)},
      _latitude{spec.latitude * kRadian} {
    const auto polar = _figure.PolarAuthalic();
    if (_side != 0) {
      _scale = std::sqrt(2 * polar);
      return;
    }
    const Turn at{_latitude};
    const auto sin = _figure.Authalic(at.sin) / polar;
    _origin = {sin, std::sqrt(1 - sin * sin)};
    _scale = std::sqrt(polar / 2);
    _stretch = _figure.ParallelRadius(at) / (_scale * _origin.cos);
  }

  Place Forward(double turn, double latitude) const noexcept {
    const auto authalic = _figure.AuthalicLatitude(latitude);
    if (_side != 0) {
      const auto radius = _scale * std::sin((kHalfPi - _side * authalic) / 2);
      const Turn across{turn};
      return {radius * across.sin, -_side * radius * across.cos};
    }
    const auto [cos, x, y] = Sighting::Of(_origin, turn, authalic);
    constexpr double kOpposite = 1e-10;
    if (1 + cos < kOpposite) {
      return {kNoPlace, kNoPlace};
    }
    const auto spread = _scale * std::sqrt(2 / (1 + cos));
    return {_stretch * spread * x, spread / _stretch * y};
  }

  Place Inverse(double x, double y) const noexcept {
    if (_side != 0) {
      const auto half = std::hypot(x, y) / _scale;
      return half > 1 ? Place{kNoPlace, kNoPlace}
                      : Place{std::atan2(x, -_side * y),
                              _figure.LatitudeOfAuthalic(
                                _side * (kHalfPi - 2 * std::asin(half)))};
    }
    const auto east = x / (_scale * _stretch);
    const auto north = y * _stretch / _scale;
    const auto radius = std::hypot(east, north);
    if (radius < kCentre) {
      return {0, _latitude};
    }
    if (radius > 2) {
      return {kNoPlace, kNoPlace};
    }
    const auto [turn, authalic] = Sighting::Back(
      _origin, east, north, radius, Turn{2 * std::asin(radius / 2)});
    return {turn, _figure.LatitudeOfAuthalic(authalic)};
  }

 private:
  Figure _figure;
  double _side;
  double _latitude;
  double _scale;
  double _stretch = 1;
  Turn _origin{0, 1};
};

class Stereographic {
 public:
  explicit Stereographic(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening}, _side{SideOfPole(spec.latitude)} {
    const auto e = _figure.Eccentricity();
    if (_side != 0) {
      const auto parallel = spec.true_scale.value_or(90);
      if (std::abs(parallel) == 90) {
        _scale = 2 * spec.scale /
                 std::sqrt(std::pow(1 + e, 1 + e) * std::pow(1 - e, 1 - e));
      } else {
        const Turn at{std::abs(parallel) * kRadian};
        _scale = _figure.ParallelRadius(at) / _figure.Shrinking(at);
      }
      return;
    }
    const Turn at{spec.latitude * kRadian};
    _origin = Conformal(at);
    _scale = 2 * spec.scale * _figure.ParallelRadius(at) / _origin.cos;
  }

  Place Forward(double turn, double latitude) const noexcept {
    if (_side != 0) {
      const auto up = _side * latitude;
      const auto radius =
        up == kHalfPi ? 0 : _scale * _figure.Shrinking(Turn{up});
      const Turn across{turn};
      return {radius * across.sin, -_side * radius * across.cos};
    }
    const auto at = Conformal(Turn{latitude});
    const Turn across{turn};
    const auto denominator =
      1 + _origin.sin * at.sin + _origin.cos * at.cos * across.cos;
    if (denominator < kCentre) {
      return {kNoPlace, kNoPlace};
    }
    const auto spread = _scale / denominator;
    return {
      spread * at.cos * across.sin,
      spread * (_origin.cos * at.sin - _origin.sin * at.cos * across.cos)};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto radius = std::hypot(x, y);
    if (_side != 0) {
      return {
        radius == 0 ? 0 : std::atan2(x, -_side * y),
        _side * (radius == 0 ? kHalfPi
                             : _figure.LatitudeOfShrinking(radius / _scale))};
    }
    if (radius == 0) {
      return {0, _figure.LatitudeOfConformal(_origin.sin / _origin.cos)};
    }
    const auto [turn, conformal] = Sighting::Back(
      _origin, x, y, radius, Turn{2 * std::atan2(radius, _scale)});
    return {turn, _figure.LatitudeOfConformal(std::tan(conformal))};
  }

 private:
  Turn Conformal(const Turn& latitude) const noexcept {
    const auto tan = _figure.ConformalTangent(latitude);
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    return {tan * cos, cos};
  }

  Figure _figure;
  double _side;
  double _scale;
  Turn _origin{0, 1};
};

class ObliqueStereographic {
 public:
  explicit ObliqueStereographic(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening} {
    const Turn at{spec.latitude * kRadian};
    const auto e2 = _figure.SquaredEccentricity();
    _power = std::sqrt(1 + e2 * Square(Square(at.cos)) / (1 - e2));
    const auto sin = at.sin / _power;
    _origin = {sin, std::sqrt(1 - sin * sin)};
    _constant =
      std::atanh(sin) - _power * std::asinh(_figure.ConformalTangent(at));
    _scale = 2 * spec.scale * std::sqrt(1 - e2) / (1 - e2 * at.sin * at.sin);
  }

  Place Forward(double turn, double latitude) const noexcept {
    const auto tan =
      std::sinh(_power * std::asinh(_figure.ConformalTangent(Turn{latitude})) +
                _constant);
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    const auto sin = tan * cos;
    const Turn across{_power * turn};
    const auto denominator =
      1 + _origin.sin * sin + _origin.cos * cos * across.cos;
    if (denominator < kCentre) {
      return {kNoPlace, kNoPlace};
    }
    const auto spread = _scale / denominator;
    return {spread * cos * across.sin,
            spread * (_origin.cos * sin - _origin.sin * cos * across.cos)};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto radius = std::hypot(x, y);
    const auto [turn, up] =
      radius == 0 ? Place{0, std::asin(_origin.sin)}
                  : Sighting::Back(_origin, x, y, radius,
                                   Turn{2 * std::atan2(radius, _scale)});
    return {turn / _power, _figure.LatitudeOfConformal(std::sinh(
                             (std::asinh(std::tan(up)) - _constant) / _power))};
  }

 private:
  Figure _figure;
  double _power;
  double _constant;
  double _scale;
  Turn _origin{0, 1};
};

class AzimuthalEquidistant {
 public:
  explicit AzimuthalEquidistant(const ProjectionSpec& spec) noexcept
    : _side{SideOfPole(spec.latitude)},
      _arc{spec.flattening},
      _spheroid{1, spec.flattening},
      _origin{_spheroid.At(0, spec.latitude)} {}

  Place Forward(double turn, double latitude) const noexcept {
    if (_side != 0) {
      const auto radius = _arc.To(kHalfPi) - _side * _arc.To(latitude);
      const Turn across{turn};
      return {radius * across.sin, -_side * radius * across.cos};
    }
    const auto way = _spheroid.Connect(
      _origin, _spheroid.At(turn / kRadian, latitude / kRadian), false);
    return {way.length * way.start.sin, way.length * way.start.cos};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto radius = std::hypot(x, y);
    if (_spheroid.Flattening() == 0 && radius > std::numbers::pi + kCentre) {
      return {kNoPlace, kNoPlace};
    }
    if (_side != 0) {
      return {std::atan2(x, -_side * y),
              _side * _arc.Latitude(_arc.To(kHalfPi) - radius)};
    }
    if (radius < kCentre) {
      return {0, _origin.latitude * kRadian};
    }
    const auto stop =
      GeodesicLine{_spheroid, _origin, {x / radius, y / radius}}.At(radius);
    return {stop.longitude * kRadian, stop.latitude * kRadian};
  }

 private:
  double _side;
  MeridianArc _arc;
  Spheroid _spheroid;
  Spheroid::Position _origin;
};

class Guam {
 public:
  explicit Guam(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _arc{spec.flattening},
      _latitude{spec.latitude * kRadian},
      _origin{_arc.To(_latitude)} {}

  Place Forward(double turn, double latitude) const noexcept {
    const Turn at{latitude};
    const auto x = turn * _figure.ParallelRadius(at);
    return {x, _arc.To(latitude, at) - _origin + turn * x * at.sin / 2};
  }

  Place Inverse(double x, double y) const noexcept {
    auto latitude = _latitude;
    constexpr int kSteps = 6;
    for (int step = 0; step != kSteps; ++step) {
      const Turn at{latitude};
      latitude = _arc.Latitude(_origin + y -
                               x * x / 2 * at.sin / at.cos /
                                 _figure.NormalRadius(at.sin));
    }
    return {x / _figure.ParallelRadius(Turn{latitude}), latitude};
  }

 private:
  Figure _figure;
  MeridianArc _arc;
  double _latitude;
  double _origin;
};

class Orthographic {
 public:
  explicit Orthographic(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _side{SideOfPole(spec.latitude)},
      _scale{spec.scale},
      _latitude{spec.latitude * kRadian},
      _origin{OriginOf(spec)},
      _rotation{spec.azimuth.value_or(0) * kRadian},
      _normal{_figure.NormalRadius(_origin.sin)} {}

  Place Forward(double turn, double latitude) const noexcept {
    const auto [cos, x, y] = Sighting::Of(_origin, turn, latitude);
    if (cos < -kCentre) {
      return {kNoPlace, kNoPlace};
    }
    const auto sin = std::sin(latitude);
    const auto normal = _figure.NormalRadius(sin);
    const auto east = normal * x;
    const auto north = normal * y + _figure.SquaredEccentricity() *
                                      (_normal * _origin.sin - normal * sin) *
                                      _origin.cos;
    return {_scale * (_rotation.cos * east - _rotation.sin * north),
            _scale * (_rotation.sin * east + _rotation.cos * north)};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto east = (_rotation.cos * x + _rotation.sin * y) / _scale;
    const auto north = (_rotation.cos * y - _rotation.sin * x) / _scale;
    const auto e2 = _figure.SquaredEccentricity();
    constexpr double kEdge = 1 + 1e-10;
    if (_side != 0) {
      const auto squared = east * east + north * north;
      if (squared > kEdge) {
        return {kNoPlace, kNoPlace};
      }
      return {
        std::atan2(east, -_side * north),
        _side * Arccosine(std::sqrt(squared * (1 - e2) / (1 - e2 * squared)))};
    }
    const auto shifted = (north - e2 * _normal * _origin.sin * _origin.cos) *
                         std::sqrt(1 - e2 * _origin.cos * _origin.cos);
    const auto radius = std::hypot(east, shifted);
    if (radius > kEdge) {
      return {kNoPlace, kNoPlace};
    }
    const auto sin = std::min(radius, 1.0);
    const auto guess = radius < kCentre
                         ? Place{0, _latitude}
                         : Sighting::Back(_origin, east, shifted, radius,
                                          {sin, std::sqrt(1 - sin * sin)});
    return _figure.IsSphere() ? guess : InvertByNewton(*this, x, y, guess);
  }

 private:
  Figure _figure;
  double _side;
  double _scale;
  double _latitude;
  Turn _origin;
  Turn _rotation;
  double _normal;
};

class Gnomonic {
 public:
  explicit Gnomonic(const ProjectionSpec& spec) noexcept
    : _origin{OriginOf(spec)},
      _spheroid{1, spec.flattening},
      _centre{_spheroid.At(0, spec.latitude)} {}

  Place Forward(double turn, double latitude) const noexcept {
    if (_spheroid.Flattening() == 0) {
      const auto [cos, x, y] = Sighting::Of(_origin, turn, latitude);
      return cos <= kCentre ? Place{kNoPlace, kNoPlace}
                            : Place{x / cos, y / cos};
    }
    const auto way = _spheroid.Connect(
      _centre, _spheroid.At(turn / kRadian, latitude / kRadian), false);
    const auto spread =
      GeodesicLine{_spheroid, _centre, way.start}.SpreadAt(way.length);
    if (spread.scale <= 0) {
      return {kNoPlace, kNoPlace};
    }
    const auto radius = spread.reduced_length / spread.scale;
    return {radius * way.start.sin, radius * way.start.cos};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto radius = std::hypot(x, y);
    if (radius < kCentre) {
      return {0, _centre.latitude * kRadian};
    }
    if (_spheroid.Flattening() == 0) {
      return Sighting::Back(_origin, x, y, radius, Turn{std::atan(radius)});
    }
    const GeodesicLine line{_spheroid, _centre, {x / radius, y / radius}};
    const bool is_near = radius <= 1;
    const auto goal = is_near ? radius : 1 / radius;
    const auto distance = Newton(std::atan(radius), 1e-14, [&](double reached) {
      const auto [reduced, scale] = line.SpreadAt(reached);
      return is_near ? (reduced - goal * scale) * scale
                     : (goal * reduced - scale) * reduced;
    });
    const auto stop = line.At(distance);
    return {stop.longitude * kRadian, stop.latitude * kRadian};
  }

 private:
  Turn _origin;
  Spheroid _spheroid;
  Spheroid::Position _centre;
};

class Perspective {
 public:
  explicit Perspective(const ProjectionSpec& spec) noexcept
    : _origin{OriginOf(spec)},
      _latitude{spec.latitude * kRadian},
      _height{spec.height / spec.radius},
      _distance{1 + _height},
      _azimuth{spec.azimuth.value_or(0) * kRadian},
      _tilt{spec.tilt * kRadian} {}

  Place Forward(double turn, double latitude) const noexcept {
    auto [cos, x, y] = Sighting::Of(_origin, turn, latitude);
    if (cos < 1 / _distance) {
      return {kNoPlace, kNoPlace};
    }
    const auto spread = _height / (_distance - cos);
    x *= spread;
    y *= spread;
    if (_tilt.sin == 0) {
      return {x, y};
    }
    const auto up = y * _azimuth.cos + x * _azimuth.sin;
    const auto shrinking = 1 / (up * _tilt.sin / _height + _tilt.cos);
    return {
      (x * _azimuth.cos - y * _azimuth.sin) * _tilt.cos * shrinking,
      up * shrinking,
    };
  }

  Place Inverse(double x, double y) const noexcept {
    if (_tilt.sin != 0) {
      const auto spread = _height / (_height - y * _tilt.sin);
      const auto across = x * spread;
      const auto up = y * _tilt.cos * spread;
      x = across * _azimuth.cos + up * _azimuth.sin;
      y = up * _azimuth.cos - across * _azimuth.sin;
    }
    const auto radius = std::hypot(x, y);
    if (radius <= kCentre) {
      return {0, _latitude};
    }
    const auto root = 1 - radius * radius * (_distance + 1) / _height;
    if (root < 0) {
      return {kNoPlace, kNoPlace};
    }
    const auto sin =
      (_distance - std::sqrt(root)) / (_height / radius + radius / _height);
    return Sighting::Back(_origin, x, y, radius,
                          {sin, std::sqrt(1 - sin * sin)});
  }

 private:
  Turn _origin;
  double _latitude;
  double _height;
  double _distance;
  Turn _azimuth;
  Turn _tilt;
};

class Geostationary {
 public:
  explicit Geostationary(const ProjectionSpec& spec) noexcept
    : _squared_polar{Square(1 - spec.flattening)},
      _polar{1 - spec.flattening},
      _height{spec.height / spec.radius},
      _distance{1 + _height},
      _sweeps_x{spec.is_variant} {}

  Place Forward(double turn, double latitude) const noexcept {
    const Turn at{std::atan(_squared_polar * std::tan(latitude))};
    const Turn across{turn};
    const auto radius = _polar / std::hypot(_polar * at.cos, at.sin);
    const auto x = radius * across.cos * at.cos;
    const auto y = radius * across.sin * at.cos;
    const auto z = radius * at.sin;
    if ((_distance - x) * x - y * y - z * z / _squared_polar < 0) {
      return {kNoPlace, kNoPlace};
    }
    const auto away = _distance - x;
    return _sweeps_x ? Place{_height * std::atan(y / std::hypot(z, away)),
                             _height * std::atan(z / away)}
                     : Place{_height * std::atan(y / away),
                             _height * std::atan(z / std::hypot(y, away))};
  }

  Place Inverse(double x, double y) const noexcept {
    auto across = std::tan(x / _height);
    auto up = std::tan(y / _height);
    if (_sweeps_x) {
      across *= std::hypot(1, up);
    } else {
      up *= std::hypot(1, across);
    }
    const auto a = across * across + up * up / _squared_polar + 1;
    const auto root = _distance * _distance - a * (_distance * _distance - 1);
    if (root < 0) {
      return {kNoPlace, kNoPlace};
    }
    const auto k = (_distance - std::sqrt(root)) / a;
    const auto from_centre = _distance - k;
    across *= k;
    up *= k;
    return {std::atan2(across, from_centre),
            std::atan(up / _squared_polar / std::hypot(from_centre, across))};
  }

 private:
  double _squared_polar;
  double _polar;
  double _height;
  double _distance;
  bool _sweeps_x;
};

class TwoPointEquidistant {
 public:
  explicit TwoPointEquidistant(const ProjectionSpec& spec) noexcept
    : _first{spec.first_parallel * kRadian},
      _second{spec.second_parallel * kRadian} {
    const auto apart =
      std::remainder(spec.second_longitude - spec.first_longitude, 360) *
      kRadian;
    const Turn between{apart};
    const auto x = _second.cos * between.sin;
    const auto y =
      _first.cos * _second.sin - _first.sin * _second.cos * between.cos;
    _apart =
      std::atan2(std::hypot(x, y), _first.sin * _second.sin +
                                     _first.cos * _second.cos * between.cos);
    const Turn azimuth{std::atan2(x, y)};
    _half = apart / 2;
    _area = _first.cos * _second.cos * between.sin;
    const auto pole = std::asin(_first.cos * azimuth.sin);
    _pole = Turn{pole};
    _start = std::atan2(_first.cos * azimuth.cos, _first.sin) - _apart / 2;
    _turned =
      kHalfPi - std::atan2(azimuth.sin * _first.sin, azimuth.cos) - _half;
  }

  Place Forward(double turn, double latitude) const noexcept {
    const Turn at{latitude};
    const Turn to_first{turn + _half};
    const Turn to_second{turn - _half};
    const auto first = Square(
      Arccosine(_first.sin * at.sin + _first.cos * at.cos * to_first.cos));
    const auto second = Square(
      Arccosine(_second.sin * at.sin + _second.cos * at.cos * to_second.cos));
    const auto difference = first - second;
    const auto squared = _apart * _apart;
    const auto height =
      std::sqrt(
        std::max(4 * squared * second - Square(squared - difference), 0.0)) /
      (2 * _apart);
    const bool is_below =
      _area * at.sin - at.cos * (_first.cos * _second.sin * to_first.sin -
                                 _first.sin * _second.cos * to_second.sin) <
      0;
    return {difference / (2 * _apart), is_below ? -height : height};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto half = _apart / 2;
    const auto first = std::cos(std::hypot(y, x + half));
    const auto second = std::cos(std::hypot(y, x - half));
    const auto sum = (first + second) * std::tan(half);
    const auto difference = first - second;
    const auto cos = std::hypot(sum, difference) / (2 * std::sin(half));
    constexpr double kMost = 1 + 1e-12;
    if (cos > kMost) {
      return {kNoPlace, kNoPlace};
    }
    const auto up = std::copysign(Arccosine(cos), y);
    const Turn at{up};
    const Turn along{-std::atan2(difference, sum) - _start};
    return {std::atan2(at.cos * along.sin,
                       _pole.sin * at.cos * along.cos - _pole.cos * at.sin) +
              _turned,
            Arcsine(_pole.sin * at.sin + _pole.cos * at.cos * along.cos)};
  }

 private:
  Turn _first;
  Turn _second;
  double _apart;
  double _half;
  double _area;
  double _start;
  double _turned;
  Turn _pole{0, 1};
};

class ColombiaUrban {
 public:
  explicit ColombiaUrban(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _latitude{spec.latitude * kRadian},
      _height{spec.height / spec.radius} {
    const auto sin = std::sin(_latitude);
    const auto normal = _figure.NormalRadius(sin);
    _radius = _figure.MeridianRadius(sin);
    _across = 1 + _height / normal;
    _bend = std::tan(_latitude) / (2 * _radius * normal);
  }

  Place Forward(double turn, double latitude) const noexcept {
    const auto parallel = turn * _figure.ParallelRadius(Turn{latitude});
    const auto middle = std::sin((latitude + _latitude) / 2);
    const auto growth = 1 + _height / _figure.MeridianRadius(middle);
    return {
      _across * parallel,
      growth * _radius * (latitude - _latitude + _bend * parallel * parallel)};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto grown = 1 + _height;
    const auto parallel = x / grown;
    const auto latitude =
      _latitude +
      y / (_radius * (1 + _height / (1 - _figure.SquaredEccentricity()))) -
      _bend * parallel * parallel;
    return {parallel / _figure.ParallelRadius(Turn{latitude}), latitude};
  }

 private:
  Figure _figure;
  double _latitude;
  double _height;
  double _radius;
  double _across;
  double _bend;
};

class NewZealandGrid {
 public:
  explicit NewZealandGrid(const ProjectionSpec& spec) noexcept
    : _latitude{spec.latitude * kRadian} {}

  Place Forward(double turn, double latitude) const noexcept {
    constexpr double kIsometric[] = {
      .6399175073, -.1358797613, .063294409, -.02526853, .0117879,
      -.0055161,   .0026906,     -.001333,   .00067,     -.00034};
    const auto change = (latitude - _latitude) / kUnit;
    double sum = 0;
    for (size_t at = std::size(kIsometric); at-- != 0;) {
      sum = kIsometric[at] + change * sum;
    }
    const auto [value, slope] = Polynomial({sum * change, turn});
    return {value.y, value.x};
  }

  Place Inverse(double x, double y) const noexcept {
    constexpr double kLatitudes[] = {1.5627014243, .5185406398, -.03333098,
                                     -.1052906,    -.0368594,   .007317,
                                     .01220,       .00394,      -.0013};
    Place z{y, x};
    constexpr int kMostSteps = 20;
    constexpr double kEnough = 1e-14;
    for (int step = 0; step != kMostSteps; ++step) {
      const auto [value, slope] = Polynomial(z);
      const Place miss{value.x - y, value.y - x};
      const auto size = slope.x * slope.x + slope.y * slope.y;
      const Place change{(miss.x * slope.x + miss.y * slope.y) / size,
                         (miss.y * slope.x - miss.x * slope.y) / size};
      z = {z.x - change.x, z.y - change.y};
      if (!(std::abs(change.x) + std::abs(change.y) > kEnough)) {
        break;
      }
    }
    double sum = 0;
    for (size_t at = std::size(kLatitudes); at-- != 0;) {
      sum = kLatitudes[at] + z.x * sum;
    }
    return {z.y, _latitude + z.x * sum * kUnit};
  }

 private:
  static constexpr double kUnit = 100000 * kRadian / 3600;

  struct Value {
    Place value;
    Place slope;
  };

  static Value Polynomial(const Place& z) noexcept {
    constexpr Place kTerms[] = {
      {.7557853228, 0},          {.249204646, .003371507},
      {-.001541739, .041058560}, {-.10162907, .01727609},
      {-.26623489, -.36249218},  {-.6870983, -1.1651967}};
    const auto times = [&](const Place& a) {
      return Place{a.x * z.x - a.y * z.y, a.x * z.y + a.y * z.x};
    };
    Place value{0, 0};
    Place slope{0, 0};
    for (size_t at = std::size(kTerms); at-- != 0;) {
      const auto grown = times(slope);
      slope = {grown.x + value.x, grown.y + value.y};
      const auto next = times(value);
      value = {next.x + kTerms[at].x, next.y + kTerms[at].y};
    }
    const auto grown = times(slope);
    return {.value = times(value),
            .slope = {grown.x + value.x, grown.y + value.y}};
  }

  double _latitude;
};

}  // namespace irs::geo
