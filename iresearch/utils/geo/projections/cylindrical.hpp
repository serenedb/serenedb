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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/projection_spec.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"

namespace irs::geo {

class Mercator {
 public:
  explicit Mercator(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _scale{spec.true_scale
               ? _figure.ParallelRadius(Turn{*spec.true_scale * kRadian})
               : spec.scale} {}

  IRS_FORCE_INLINE Place Forward(double turn, double latitude) const noexcept {
    return {
      _scale * turn,
      _scale * HyperbolicArcsine(_figure.ConformalTangent(Turn{latitude}))};
  }

  IRS_FORCE_INLINE Place Inverse(double x, double y) const noexcept {
    return {x / _scale,
            _figure.LatitudeOfConformal(HyperbolicSine(y / _scale))};
  }

 private:
  Figure _figure;
  double _scale;
};

class TransverseMercator {
 public:
  explicit TransverseMercator(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _to_rectifying{LatitudeSeries::Way::ConformalToRectifying,
                     spec.flattening},
      _to_conformal{LatitudeSeries::Way::RectifyingToConformal,
                    spec.flattening},
      _scale{spec.scale * MeridianArc{spec.flattening}.Radius()} {
    _origin = Forward(0, spec.latitude * kRadian).y;
  }

  IRS_FORCE_INLINE Place Forward(double turn, double latitude) const noexcept {
    const auto tan = _figure.ConformalTangent(Turn{latitude});
    const Turn across{turn};
    const auto per = 1 / std::sqrt(tan * tan + across.cos * across.cos);
    const auto sinh = across.sin * per;
    const auto cosh = std::sqrt(1 + sinh * sinh);
    const auto change =
      _to_rectifying.At(tan * per, across.cos * per, sinh, cosh);
    const auto east = HyperbolicArcsine(sinh);
    const auto scale = std::abs(east) <= kFarthest ? _scale : kNoPlace;
    return {scale * (east + change.y),
            scale * (Arctangent(tan, across.cos) + change.x) - _origin};
  }

  IRS_FORCE_INLINE Place Inverse(double x, double y) const noexcept {
    const auto along = (y + _origin) / _scale;
    const auto east = x / _scale;
    const auto across = std::abs(east) <= kFarthest ? east : kNoPlace;
    const auto grown = Exponential(across);
    const auto shrunk = 1 / grown;
    const Turn rectifying{along};
    const auto change =
      _to_conformal.At(rectifying.sin, rectifying.cos, (grown - shrunk) / 2,
                       (grown + shrunk) / 2);
    const Turn conformal{along + change.x};
    const auto sinh = HyperbolicSine(across + change.y);
    const auto tan =
      conformal.sin / std::sqrt(sinh * sinh + conformal.cos * conformal.cos);
    return {Arctangent(sinh, conformal.cos), _figure.LatitudeOfConformal(tan)};
  }

 private:
  static constexpr double kFarthest = 2.623395162778;

  Figure _figure;
  LatitudeSeries _to_rectifying;
  LatitudeSeries _to_conformal;
  double _scale;
  double _origin = 0;
};

class ZonedMercator {
 public:
  explicit ZonedMercator(const ProjectionSpec& spec) noexcept
    : _mercator{spec},
      _width{spec.zone_width * kRadian},
      _step{1000000 / spec.radius} {}

  Place Forward(double turn, double latitude) const noexcept {
    constexpr double kEdge = 1e-12;
    const auto around = turn < 0 ? turn + 2 * std::numbers::pi : turn;
    const auto zone = std::floor(around / _width + kEdge) + 1;
    const auto [x, y] =
      _mercator.Forward(around - (zone - 0.5) * _width, latitude);
    return {x + zone * _step, y};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto zone = std::floor(x / _step + 0.5);
    const auto [turn, latitude] = _mercator.Inverse(x - zone * _step, y);
    return {turn + (zone - 0.5) * _width, latitude};
  }

 private:
  TransverseMercator _mercator;
  double _width;
  double _step;
};

class ObliqueMercator {
 public:
  explicit ObliqueMercator(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening} {
    constexpr double kEquator = 1e-10;
    const auto e2 = _figure.SquaredEccentricity();
    const auto latitude = spec.latitude * kRadian;
    const auto polar = std::sqrt(1 - e2);
    double d = 1;
    double f = 1;
    if (std::abs(latitude) > kEquator) {
      const Turn origin{latitude};
      const auto part = 1 - e2 * origin.sin * origin.sin;
      _b = std::sqrt(1 + e2 * Square(Square(origin.cos)) / (1 - e2));
      _a = _b * spec.scale * polar / part;
      d = _b * polar / (origin.cos * std::sqrt(part));
      f = std::copysign(std::sqrt(std::max(d * d - 1, 0.0)), latitude) + d;
      _e = f * std::pow(_figure.Shrinking(origin), _b);
    } else {
      _b = 1 / polar;
      _a = spec.scale;
      _e = 1;
    }
    double skew = 0;
    double azimuth = 0;
    double rectified = 0;
    if (spec.azimuth || spec.rectified) {
      if (spec.azimuth) {
        azimuth = *spec.azimuth * kRadian;
        skew = Arcsine(std::sin(azimuth) / d);
        rectified = spec.rectified ? *spec.rectified * kRadian : azimuth;
      } else {
        rectified = *spec.rectified * kRadian;
        skew = rectified;
        azimuth = Arcsine(d * std::sin(skew));
      }
      _shift = -Arcsine((f - 1 / f) / 2 * std::tan(skew)) / _b;
    } else {
      const auto h = Power(spec.first_parallel * kRadian);
      const auto l = Power(spec.second_parallel * kRadian);
      const auto grown = _e / h;
      const auto p = (l - h) / (l + h);
      const auto j = (_e * _e - l * h) / (_e * _e + l * h);
      const auto first = spec.first_longitude * kRadian;
      const auto apart = std::remainder(
        spec.first_longitude * kRadian - spec.second_longitude * kRadian,
        2 * std::numbers::pi);
      const auto centre =
        first - apart / 2 - std::atan(j * std::tan(_b * apart / 2) / p) / _b;
      _shift =
        std::remainder(centre - spec.longitude * kRadian, 2 * std::numbers::pi);
      skew = std::atan(
        2 *
        std::sin(_b * std::remainder(first - centre, 2 * std::numbers::pi)) /
        (grown - 1 / grown));
      azimuth = Arcsine(d * std::sin(skew));
      rectified = azimuth;
    }
    _skew = Turn{skew};
    _rotation = Turn{rectified};
    _along = _a / _b;
    _offset =
      spec.is_variant
        ? 0
        : std::copysign(
            std::abs(_along * std::atan2(std::sqrt(std::max(d * d - 1, 0.0)),
                                         std::cos(azimuth))),
            latitude);
    _north_pole = _along * std::log(std::tan(kQuarterPi - skew / 2));
    _south_pole = _along * std::log(std::tan(kQuarterPi + skew / 2));
  }

  Place Forward(double turn, double latitude) const noexcept {
    constexpr double kPole = 1e-10;
    constexpr double kRight = 1e-7;
    double u;
    double v;
    if (std::abs(std::abs(latitude) - kHalfPi) > kPole) {
      const auto w = _e / Power(latitude);
      const auto s = (w - 1 / w) / 2;
      const auto t = (w + 1 / w) / 2;
      const auto apart = std::remainder(turn - _shift, 2 * std::numbers::pi);
      const Turn across{_b * apart};
      const auto up = (s * _skew.sin - across.sin * _skew.cos) / t;
      if (std::abs(std::abs(up) - 1) < kPole) {
        return {kNoPlace, kNoPlace};
      }
      v = _along / 2 * std::log((1 - up) / (1 + up));
      u = std::abs(across.cos) < kRight
            ? _a * apart
            : _along *
                std::atan2(s * _skew.cos + across.sin * _skew.sin, across.cos);
    } else {
      v = latitude > 0 ? _north_pole : _south_pole;
      u = _along * latitude;
    }
    u -= _offset;
    return {v * _rotation.cos + u * _rotation.sin,
            u * _rotation.cos - v * _rotation.sin};
  }

  Place Inverse(double x, double y) const noexcept {
    constexpr double kPole = 1e-10;
    const auto v = x * _rotation.cos - y * _rotation.sin;
    const auto u = y * _rotation.cos + x * _rotation.sin + _offset;
    const auto q = std::exp(-v / _along);
    const auto s = (q - 1 / q) / 2;
    const auto t = (q + 1 / q) / 2;
    const Turn across{u / _along};
    const auto up = (across.sin * _skew.cos + s * _skew.sin) / t;
    if (std::abs(std::abs(up) - 1) < kPole) {
      return {_shift, std::copysign(kHalfPi, up)};
    }
    const auto shrinking =
      std::pow(_e / std::sqrt((1 + up) / (1 - up)), 1 / _b);
    return {
      _shift -
        std::atan2(s * _skew.cos - across.sin * _skew.sin, across.cos) / _b,
      _figure.LatitudeOfShrinking(shrinking)};
  }

 private:
  double Power(double latitude) const noexcept {
    return std::pow(_figure.Shrinking(Turn{latitude}), _b);
  }

  Figure _figure;
  double _a;
  double _b;
  double _e;
  double _along;
  double _shift;
  double _offset;
  double _north_pole;
  double _south_pole;
  Turn _skew{0, 1};
  Turn _rotation{0, 1};
};

class SwissMercator {
 public:
  explicit SwissMercator(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening} {
    const Turn origin{spec.latitude * kRadian};
    const auto e2 = _figure.SquaredEccentricity();
    _power = std::sqrt(1 + e2 * Square(Square(origin.cos)) / (1 - e2));
    const auto sin = origin.sin / _power;
    _origin = Turn{sin, std::sqrt(1 - sin * sin)};
    _constant =
      std::atanh(sin) - _power * std::asinh(_figure.ConformalTangent(origin));
    _scale =
      spec.scale * std::sqrt(1 - e2) / (1 - e2 * origin.sin * origin.sin);
  }

  Place Forward(double turn, double latitude) const noexcept {
    const auto tan =
      std::sinh(_power * std::asinh(_figure.ConformalTangent(Turn{latitude})) +
                _constant);
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    const Turn across{_power * turn};
    const auto up =
      Arcsine(_origin.cos * tan * cos - _origin.sin * cos * across.cos);
    return {_scale * Arcsine(cos * across.sin / std::cos(up)),
            _scale * std::asinh(std::tan(up))};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto tan = std::sinh(y / _scale);
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    const Turn across{x / _scale};
    const auto up =
      Arcsine(_origin.cos * tan * cos + _origin.sin * cos * across.cos);
    const auto turn = Arcsine(cos * across.sin / std::cos(up)) / _power;
    return {turn, _figure.LatitudeOfConformal(std::sinh(
                    (std::asinh(std::tan(up)) - _constant) / _power))};
  }

 private:
  Figure _figure;
  double _power;
  double _constant;
  double _scale;
  Turn _origin{0, 1};
};

class LabordeMercator {
 public:
  explicit LabordeMercator(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening}, _latitude{spec.latitude * kRadian} {
    const Turn origin{_latitude};
    const auto normal = _figure.NormalRadius(origin.sin);
    const auto meridian = _figure.MeridianRadius(origin.sin);
    _scale = spec.scale * std::sqrt(normal * meridian);
    _sphere = std::atan(std::sqrt(meridian / normal) * std::tan(_latitude));
    _power = origin.sin / std::sin(_sphere);
    _constant = std::asinh(std::tan(_sphere)) -
                _power * std::asinh(_figure.ConformalTangent(origin));
    const auto twice = 2 * spec.azimuth.value_or(0) * kRadian;
    const auto part = 1 / (12 * _scale * _scale);
    _ca = (1 - std::cos(twice)) * part;
    _cb = std::sin(twice) * part;
  }

  Place Forward(double turn, double latitude) const noexcept {
    const auto sphere = Sphere(latitude);
    const Turn at{sphere};
    const auto cos2 = at.cos * at.cos;
    const auto sin2 = at.sin * at.sin;
    const auto power2 = _power * _power;
    const auto i4 = _power * at.cos;
    const auto i2 = _power * i4 * at.sin / 2;
    const auto i3 = i2 * power2 * (5 * cos2 - sin2) / 12;
    const auto i5 = i4 * power2 * (cos2 - sin2) / 6;
    const auto i6 = i4 * power2 * power2 *
                    (5 * cos2 * cos2 + sin2 * (sin2 - 18 * cos2)) / 120;
    const auto turn2 = turn * turn;
    const auto x = _scale * turn * (i4 + turn2 * (i5 + turn2 * i6));
    const auto y = _scale * (sphere - _sphere + turn2 * (i2 + turn2 * i3));
    const auto v1 = 3 * x * y * y - x * x * x;
    const auto v2 = y * y * y - 3 * x * x * y;
    return {x + _ca * v1 + _cb * v2, y + _ca * v2 - _cb * v1};
  }

  Place Inverse(double x, double y) const noexcept {
    return InvertByNewton(*this, x, y,
                          {x / (_scale * std::cos(_latitude)), _latitude + y});
  }

 private:
  double Sphere(double latitude) const noexcept {
    return std::atan(
      std::sinh(_power * std::asinh(_figure.ConformalTangent(Turn{latitude})) +
                _constant));
  }

  Figure _figure;
  double _latitude;
  double _scale;
  double _sphere;
  double _power;
  double _constant;
  double _ca;
  double _cb;
};

class CylindricalEqualArea {
 public:
  explicit CylindricalEqualArea(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _scale{spec.true_scale
               ? _figure.ParallelRadius(Turn{*spec.true_scale * kRadian})
               : spec.scale} {}

  Place Forward(double turn, double latitude) const noexcept {
    return {_scale * turn, _figure.Authalic(std::sin(latitude)) / (2 * _scale)};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto sin = 2 * _scale * y / _figure.PolarAuthalic();
    constexpr double kBeyond = 1e-10;
    if (std::abs(sin) > 1 + kBeyond) {
      return {kNoPlace, kNoPlace};
    }
    return {x / _scale, _figure.LatitudeOfAuthalic(Arcsine(sin))};
  }

 private:
  Figure _figure;
  double _scale;
};

class Equirectangular {
 public:
  explicit Equirectangular(const ProjectionSpec& spec) noexcept
    : _arc{spec.flattening},
      _scale{Figure{spec.flattening}.ParallelRadius(
        Turn{spec.true_scale.value_or(0) * kRadian})},
      _origin{_arc.To(spec.latitude * kRadian)} {}

  Place Forward(double turn, double latitude) const noexcept {
    return {_scale * turn, _arc.To(latitude) - _origin};
  }

  Place Inverse(double x, double y) const noexcept {
    return {x / _scale, _arc.Latitude(y + _origin)};
  }

 private:
  MeridianArc _arc;
  double _scale;
  double _origin;
};

class Cassini {
 public:
  explicit Cassini(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _arc{spec.flattening},
      _origin{_arc.To(spec.latitude * kRadian)},
      _is_hyperbolic{spec.is_variant} {}

  Place Forward(double turn, double latitude) const noexcept {
    if (_figure.IsSphere()) {
      return {std::asin(std::cos(latitude) * std::sin(turn)),
              std::atan2(std::tan(latitude), std::cos(turn)) - _origin};
    }
    const Turn at{latitude};
    const auto normal = _figure.NormalRadius(at.sin);
    const auto tan = at.sin / at.cos;
    const auto t = tan * tan;
    const auto a = turn * at.cos;
    const auto a2 = a * a;
    const auto e2 = _figure.SquaredEccentricity();
    const auto c = e2 * at.cos * at.cos / (1 - e2);
    const auto x =
      normal * a * (1 - a2 * t * (1.0 / 6 + (8 - t + 8 * c) * a2 / 120));
    auto y = _arc.To(latitude, at) - _origin +
             normal * tan * a2 * (0.5 + (5 - t + 6 * c) * a2 / 24);
    if (_is_hyperbolic) {
      y -= y * y * y / (6 * _figure.MeridianRadius(at.sin) * normal);
    }
    return {x, y};
  }

  Place Inverse(double x, double y) const noexcept {
    if (_figure.IsSphere()) {
      const Turn along{y + _origin};
      return {std::atan2(std::tan(x), along.cos),
              Arcsine(along.sin * std::cos(x))};
    }
    const auto foot = _arc.Latitude(_origin + y);
    const Turn at{foot};
    const auto tan = at.sin / at.cos;
    const auto t = tan * tan;
    const auto normal = _figure.NormalRadius(at.sin);
    const auto d = x / normal;
    const auto d2 = d * d;
    return InvertByNewton(
      *this, x, y,
      {d * (1 + t * d2 * (-1.0 / 3 + (1 + 3 * t) * d2 / 15)) / at.cos,
       foot - normal * tan / _figure.MeridianRadius(at.sin) * d2 *
                (0.5 - (1 + 3 * t) * d2 / 24)});
  }

 private:
  Figure _figure;
  MeridianArc _arc;
  double _origin;
  bool _is_hyperbolic;
};

struct Gall {
  explicit Gall(const ProjectionSpec&) noexcept {}

  static constexpr double kHeight = 1 + std::numbers::sqrt2 / 2;

  Place Forward(double turn, double latitude) const noexcept {
    return {turn / std::numbers::sqrt2, kHeight * std::tan(latitude / 2)};
  }

  Place Inverse(double x, double y) const noexcept {
    return {x * std::numbers::sqrt2, 2 * std::atan(y / kHeight)};
  }
};

struct Miller {
  explicit Miller(const ProjectionSpec&) noexcept {}

  Place Forward(double turn, double latitude) const noexcept {
    return {turn, 1.25 * std::log(std::tan(kQuarterPi + 0.4 * latitude))};
  }

  Place Inverse(double x, double y) const noexcept {
    return {x, 2.5 * (std::atan(std::exp(0.8 * y)) - kQuarterPi)};
  }
};

struct CompactMiller {
  explicit CompactMiller(const ProjectionSpec&) noexcept {}

  static constexpr double kMost = 0.6000207669862655 * std::numbers::pi;

  Place Forward(double turn, double latitude) const noexcept {
    const auto l2 = latitude * latitude;
    return {turn, latitude * (0.9902 + l2 * (0.1604 - 0.03054 * l2))};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto goal = std::clamp(y, -kMost, kMost);
    return {x, Newton(goal, 1e-11, [&](double at) {
              const auto l2 = at * at;
              return (at * (0.9902 + l2 * (0.1604 - 0.03054 * l2)) - goal) /
                     (0.9902 + l2 * (3 * 0.1604 - 5 * 0.03054 * l2));
            })};
  }
};

struct Patterson {
  explicit Patterson(const ProjectionSpec&) noexcept {}

  static constexpr double kMost = 1.790857183;

  Place Forward(double turn, double latitude) const noexcept {
    const auto l2 = latitude * latitude;
    return {turn,
            latitude *
              (1.0148 + l2 * l2 * (0.23185 + l2 * (-0.14499 + 0.02406 * l2)))};
  }

  Place Inverse(double x, double y) const noexcept {
    const auto goal = std::clamp(y, -kMost, kMost);
    return {x, Newton(goal, 1e-11, [&](double at) {
              const auto l2 = at * at;
              const auto l4 = l2 * l2;
              return (at * (1.0148 +
                            l4 * (0.23185 + l2 * (-0.14499 + 0.02406 * l2))) -
                      goal) /
                     (1.0148 + l4 * (5 * 0.23185 +
                                     l2 * (7 * -0.14499 + 9 * 0.02406 * l2)));
            })};
  }
};

}  // namespace irs::geo
