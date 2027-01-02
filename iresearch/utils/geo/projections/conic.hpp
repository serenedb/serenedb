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
#include "iresearch/utils/geo/projections/oblique.hpp"

namespace irs::geo {

inline constexpr double kSameParallel = 1e-10;

struct Cone {
  struct Ray {
    double radius;
    double turn;
  };

  IRS_FORCE_INLINE Point Around(double radius, double turn) const noexcept {
    const Turn across{constant * turn};
    return {radius * across.sin, origin - radius * across.cos};
  }

  IRS_FORCE_INLINE Ray At(double x, double y) const noexcept {
    const auto side = constant < 0 ? -1.0 : 1.0;
    const auto down = origin - y;
    const auto radius = side * std::sqrt(x * x + down * down);
    return {radius, TurnAt(Arctangent(side * x, side * down) * radius,
                           radius * constant)};
  }

  double constant = 1;
  double origin = 0;
};

class LambertConic {
 public:
  explicit LambertConic(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening} {
    const auto first = spec.first_parallel * kRadian;
    const auto second = spec.second_parallel * kRadian;
    const Turn at{first};
    const auto radius = _figure.ParallelRadius(at);
    const auto shrinking = _figure.Shrinking(at);
    if (std::abs(first - second) < kSameParallel) {
      _cone.constant = at.sin;
    } else {
      const Turn other{second};
      _cone.constant = std::log(radius / _figure.ParallelRadius(other)) /
                       std::log(shrinking / _figure.Shrinking(other));
    }
    const auto constant = _cone.constant;
    _scale = spec.scale * radius / constant * std::pow(shrinking, -constant);
    _cone.origin = Radius(spec.latitude * kRadian);
  }

  IRS_FORCE_INLINE Point Forward(double turn, double latitude) const noexcept {
    return _cone.Around(Radius(latitude), turn);
  }

  IRS_FORCE_INLINE Point Inverse(double x, double y) const noexcept {
    const auto [radius, turn] = _cone.At(x, y);
    const auto constant = _cone.constant;
    const auto tan = HyperbolicSine(-Logarithm(radius / _scale) / constant);
    return {turn, radius == 0 ? std::copysign(kHalfPi, constant)
                              : _figure.LatitudeOfConformal(tan)};
  }

 private:
  IRS_FORCE_INLINE double Radius(double latitude) const noexcept {
    const auto constant = _cone.constant;
    const auto tan = _figure.ConformalTangent(Turn{latitude});
    const auto radius =
      _scale * Exponential(-constant * HyperbolicArcsine(tan));
    const auto at_pole = latitude * constant > 0 ? 0 : kNoPlace;
    return std::abs(latitude) >= kHalfPi ? at_pole : radius;
  }

  Figure _figure;
  Cone _cone;
  double _scale;
};

class AlbersConic {
 public:
  explicit AlbersConic(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening} {
    const auto first = spec.first_parallel * kRadian;
    const auto second = spec.second_parallel * kRadian;
    const Turn at{first};
    const auto radius = _figure.ParallelRadius(at);
    const auto authalic = _figure.Authalic(at.sin);
    if (std::abs(first - second) < kSameParallel) {
      _cone.constant = at.sin;
    } else {
      const Turn other{second};
      const auto other_radius = _figure.ParallelRadius(other);
      _cone.constant = (radius * radius - other_radius * other_radius) /
                       (_figure.Authalic(other.sin) - authalic);
    }
    _size = radius * radius + _cone.constant * authalic;
    _cone.origin = Radius(spec.latitude * kRadian);
  }

  IRS_FORCE_INLINE Point Forward(double turn, double latitude) const noexcept {
    return _cone.Around(Radius(latitude), turn);
  }

  IRS_FORCE_INLINE Point Inverse(double x, double y) const noexcept {
    const auto [radius, turn] = _cone.At(x, y);
    const auto constant = _cone.constant;
    const auto sin = (_size - Square(radius * constant)) /
                     (constant * _figure.PolarAuthalic());
    constexpr double kMost = 1 + 1e-7;
    return {std::abs(sin) <= kMost ? turn : kNoPlace,
            _figure.LatitudeOfAuthalic(Arcsine(sin))};
  }

 private:
  IRS_FORCE_INLINE double Radius(double latitude) const noexcept {
    const auto constant = _cone.constant;
    const auto authalic = _figure.AuthalicAt(latitude);
    return std::sqrt(std::max(_size - constant * authalic, 0.0)) / constant;
  }

  Figure _figure;
  Cone _cone;
  double _size;
};

class EquidistantConic {
 public:
  explicit EquidistantConic(const ProjectionSpec& spec) noexcept
    : _arc{spec.flattening} {
    const Figure figure{spec.flattening};
    const auto first = spec.first_parallel * kRadian;
    const auto second = spec.second_parallel * kRadian;
    const Turn at{first};
    const auto radius = figure.ParallelRadius(at);
    const auto arc = _arc.To(first);
    _cone.constant = std::abs(first - second) < kSameParallel
                       ? at.sin
                       : (radius - figure.ParallelRadius(Turn{second})) /
                           (_arc.To(second) - arc);
    _apex = arc + radius / _cone.constant;
    _cone.origin = _apex - _arc.To(spec.latitude * kRadian);
  }

  IRS_FORCE_INLINE Point Forward(double turn, double latitude) const noexcept {
    return _cone.Around(_apex - _arc.To(latitude), turn);
  }

  IRS_FORCE_INLINE Point Inverse(double x, double y) const noexcept {
    const auto [radius, turn] = _cone.At(x, y);
    return {turn, _arc.Latitude(_apex - radius)};
  }

 private:
  MeridianArc _arc;
  Cone _cone;
  double _apex;
};

class LambertNearConformal {
 public:
  explicit LambertNearConformal(const ProjectionSpec& spec) noexcept
    : _arc{spec.flattening}, _scale{spec.scale} {
    const Figure figure{spec.flattening};
    const auto latitude = spec.latitude * kRadian;
    const Turn at{latitude};
    const auto normal = figure.NormalRadius(at.sin);
    _cone.constant = at.sin;
    _cone.origin = normal * at.cos / at.sin;
    _middle = _arc.To(latitude);
    _cube = 1 / (6 * figure.MeridianRadius(at.sin) * normal);
  }

  Point Forward(double turn, double latitude) const noexcept {
    const auto s = _arc.To(latitude) - _middle;
    const auto place =
      _cone.Around(_cone.origin - s * (1 + s * s * _cube), turn);
    return {_scale * place.x, _scale * place.y};
  }

  Point Inverse(double x, double y) const noexcept {
    x /= _scale;
    y /= _scale;
    const auto angle = std::atan2(x, _cone.origin - y);
    const auto change = y - x * std::tan(angle / 2);
    const auto s = Newton(change, 1e-13, [&](double at) {
      return (at * (1 + at * at * _cube) - change) / (1 + 3 * at * at * _cube);
    });
    return {_cone.At(x, y).turn, _arc.Latitude(s + _middle)};
  }

 private:
  MeridianArc _arc;
  Cone _cone;
  double _scale;
  double _middle;
  double _cube;
};

class Polyconic {
 public:
  explicit Polyconic(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening},
      _arc{spec.flattening},
      _origin{_arc.To(spec.latitude * kRadian)} {}

  Point Forward(double turn, double latitude) const noexcept {
    if (std::abs(latitude) <= kEquator) {
      return {turn, -_origin};
    }
    const Turn at{latitude};
    const auto radius =
      std::abs(at.cos) > kEquator ? _figure.ParallelRadius(at) / at.sin : 0;
    const Turn across{turn * at.sin};
    return {radius * across.sin,
            _arc.To(latitude, at) - _origin + radius * (1 - across.cos)};
  }

  Point Inverse(double x, double y) const noexcept {
    y += _origin;
    if (std::abs(y) <= kEquator) {
      return {x, 0};
    }
    const auto e2 = _figure.SquaredEccentricity();
    const auto up = std::abs(y);
    double below = 0;
    double above = kHalfPi;
    const auto latitude =
      Newton(std::min(up, kQuarterPi), kEnough, [&](double guess) {
        const Turn at{guess};
        const auto normal = _figure.NormalRadius(at.sin);
        const auto radius = normal * at.cos / at.sin;
        const auto rest = up - _arc.To(guess, at);
        const auto miss = x * x + rest * (rest - 2 * radius);
        (miss < 0 ? below : above) = guess;
        const auto bend = e2 * at.cos * at.cos * normal * normal * normal -
                          normal / (at.sin * at.sin);
        const auto slope =
          2 * (_figure.MeridianRadius(at.sin) * (radius - rest) - rest * bend);
        const auto next = guess - miss / slope;
        return guess -
               (next >= below && next <= above ? next : (below + above) / 2);
      });
    const Turn at{latitude};
    const auto radius = _figure.ParallelRadius(at) / at.sin;
    const auto turn =
      std::atan2(x, radius - (up - _arc.To(latitude, at))) / at.sin;
    if (!(std::abs(turn) <= std::numbers::pi + kEnough)) {
      return {kNoPlace, kNoPlace};
    }
    return {turn, std::copysign(latitude, y)};
  }

 private:
  static constexpr double kEquator = 1e-10;
  static constexpr double kEnough = 1e-13;

  Figure _figure;
  MeridianArc _arc;
  double _origin;
};

class Bonne {
 public:
  explicit Bonne(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening}, _arc{spec.flattening} {
    const auto parallel = spec.first_parallel * kRadian;
    const Turn at{parallel};
    _side = std::copysign(1.0, parallel);
    _radius = _figure.ParallelRadius(at) / at.sin;
    _apex = _radius + _arc.To(parallel);
  }

  Point Forward(double turn, double latitude) const noexcept {
    const Turn at{latitude};
    const auto radius = _apex - _arc.To(latitude, at);
    if (std::abs(radius) <= kPole) {
      return {0, _radius};
    }
    const Turn across{turn * _figure.ParallelRadius(at) / radius};
    return {radius * across.sin, _radius - radius * across.cos};
  }

  Point Inverse(double x, double y) const noexcept {
    const auto down = _radius - y;
    const auto radius = std::copysign(std::sqrt(x * x + down * down), _side);
    const auto latitude = _arc.Latitude(_apex - radius);
    const auto beyond = std::abs(latitude) - kHalfPi;
    if (beyond > kPole) {
      return {kNoPlace, kNoPlace};
    }
    if (beyond > -kPole) {
      return {0, latitude};
    }
    return {TurnAt(radius * std::atan2(_side * x, _side * down),
                   _figure.ParallelRadius(Turn{latitude})),
            latitude};
  }

 private:
  static constexpr double kPole = 1e-10;

  Figure _figure;
  MeridianArc _arc;
  double _side;
  double _radius;
  double _apex;
};

template<bool IsModified>
class KrovakCone {
 public:
  using Variant = KrovakCone<true>;

  explicit KrovakCone(const ProjectionSpec& spec) noexcept
    : _sphere{spec}, _size{spec.radius} {
    const Turn axis{spec.azimuth.value_or(30.28813975277778) * kRadian};
    _axis = {-axis.sin, axis.cos};
    const auto pseudo_parallel =
      (spec.first_parallel == 0 ? 78.5 : spec.first_parallel) * kRadian;
    const Turn at{pseudo_parallel};
    _cone = at.sin;
    _radius = spec.scale * _sphere.Radius() * at.cos / at.sin *
              std::pow(std::tan(pseudo_parallel / 2 + kQuarterPi), _cone);
  }

  IRS_FORCE_INLINE Point Forward(double turn, double latitude) const noexcept {
    const auto [toward, x, y] = _sphere.See(_axis, -turn, latitude);
    const auto tan = y / std::sqrt(x * x + toward * toward);
    const auto radius = _radius * Exponential(-_cone * HyperbolicArcsine(tan));
    const Turn angle{Arctangent(x, toward) * _cone};
    Point place{radius * angle.cos, radius * angle.sin};
    if constexpr (IsModified) {
      const auto change = Change(place);
      place = {place.x - change.x, place.y - change.y};
    }
    return {-place.y, -place.x};
  }

  IRS_FORCE_INLINE Point Inverse(double x, double y) const noexcept {
    const Point given{-y, -x};
    auto place = given;
    if constexpr (IsModified) {
      constexpr int kSteps = 4;
      for (int step = 0; step != kSteps; ++step) {
        const auto change = Change(place);
        place = {given.x + change.x, given.y + change.y};
      }
    }
    constexpr double kLeast = 1e-20;
    const auto radius =
      std::max(std::sqrt(place.x * place.x + place.y * place.y), kLeast);
    const Turn angle{
      TurnAt(Arctangent(place.y, place.x) * radius, _cone * radius)};
    const auto tan = HyperbolicSine(Logarithm(_radius / radius) / _cone);
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    const auto [turn, up] = _sphere.Back(
      Sighting{cos * angle.cos, cos * angle.sin, tan * cos}.From(_axis));
    return {-turn, up};
  }

 private:
  IRS_FORCE_INLINE Point Change(const Point& place) const noexcept {
    constexpr double c1 = 2.946529277E-02;
    constexpr double c2 = 2.515965696E-02;
    constexpr double c3 = 1.193845912E-07;
    constexpr double c4 = -4.668270147E-07;
    constexpr double c5 = 9.233980362E-12;
    constexpr double c6 = 1.523735715E-12;
    constexpr double c7 = 1.696780024E-18;
    constexpr double c8 = 4.408314235E-18;
    constexpr double c9 = -8.331083518E-24;
    constexpr double c10 = -3.689471323E-24;
    const auto x = place.x * _size - 1089000;
    const auto y = place.y * _size - 654000;
    const auto x2 = x * x;
    const auto y2 = y * y;
    const auto quartic = x2 * x2 + y2 * y2 - 6 * x2 * y2;
    return {(c1 + c3 * x - c4 * y - 2 * c6 * x * y + c5 * (x2 - y2) +
             c7 * x * (x2 - 3 * y2) - c8 * y * (3 * x2 - y2) +
             4 * c9 * x * y * (x2 - y2) + c10 * quartic) /
              _size,
            (c2 + c3 * y + c4 * x + 2 * c5 * x * y + c6 * (x2 - y2) +
             c8 * x * (x2 - 3 * y2) + c7 * y * (3 * x2 - y2) -
             4 * c10 * x * y * (x2 - y2) + c9 * quartic) /
              _size};
  }

  GaussSphere _sphere;
  double _size;
  double _cone;
  double _radius;
  Turn _axis{0, 1};
};

}  // namespace irs::geo
