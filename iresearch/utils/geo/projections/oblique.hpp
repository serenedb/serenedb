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

#pragma once

#include <algorithm>
#include <cmath>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/projection_spec.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"

namespace irs::geo {

inline constexpr double kCentre = 1e-10;

inline double SideOfPole(double latitude) noexcept {
  return std::abs(latitude) == 90 ? std::copysign(1.0, latitude) : 0;
}

inline Turn OriginOf(const ProjectionSpec& spec) noexcept {
  const auto side = SideOfPole(spec.latitude);
  return side != 0 ? Turn{side, 0} : Turn{spec.latitude * kRadian};
}

struct Sighting {
  struct Found {
    IRS_FORCE_INLINE double Tangent() const noexcept {
      constexpr double kLeast = 1e-20;
      return latitude.sin / std::max(latitude.cos, kLeast);
    }
    IRS_FORCE_INLINE double Angle() const noexcept {
      return Arctangent(latitude.sin, latitude.cos);
    }

    double turn;
    Turn latitude;
  };

  IRS_FORCE_INLINE static Sighting Of(const Turn& origin, double turn,
                                      const Turn& at) noexcept {
    const Turn across{turn};
    return {origin.sin * at.sin + origin.cos * at.cos * across.cos,
            at.cos * across.sin,
            origin.cos * at.sin - origin.sin * at.cos * across.cos};
  }

  IRS_FORCE_INLINE static Sighting To(double x, double y, double radius,
                                      const Turn& angle) noexcept {
    const auto per = radius == 0 ? 0 : angle.sin / radius;
    return {angle.cos, x * per, y * per};
  }

  IRS_FORCE_INLINE Found From(const Turn& origin) const noexcept {
    const auto toward = origin.cos * cos - origin.sin * y;
    return {Arctangent(x, toward),
            {origin.sin * cos + origin.cos * y,
             std::sqrt(x * x + toward * toward)}};
  }

  double cos;
  double x;
  double y;
};

class GaussSphere {
 public:
  explicit GaussSphere(const ProjectionSpec& spec) noexcept
    : _figure{spec.flattening} {
    const auto at = OriginOf(spec);
    const auto e = _figure.Eccentricity();
    const auto e2 = _figure.SquaredEccentricity();
    _power = std::sqrt(1 + e2 * Square(Square(at.cos)) / (1 - e2));
    const auto sin = at.sin / _power;
    _origin = {sin, std::sqrt((1 - sin) * (1 + sin))};
    _constant =
      at.cos == 0
        ? std::copysign(e * std::atanh(e), at.sin)
        : std::atanh(sin) - _power * std::asinh(_figure.ConformalTangent(at));
    _radius = std::sqrt(1 - e2) / (1 - e2 * at.sin * at.sin);
  }

  const Turn& Origin() const noexcept { return _origin; }
  double Radius() const noexcept { return _radius; }

  IRS_FORCE_INLINE Sighting See(const Turn& origin, double turn,
                                double latitude) const noexcept {
    const auto tan = HyperbolicSine(
      _power * HyperbolicArcsine(_figure.ConformalTangent(Turn{latitude})) +
      _constant);
    const auto cos = 1 / std::sqrt(1 + tan * tan);
    return Sighting::Of(origin, _power * turn, {tan * cos, cos});
  }

  IRS_FORCE_INLINE Place Back(const Sighting::Found& found) const noexcept {
    return {found.turn / _power,
            _figure.LatitudeOfConformal(HyperbolicSine(
              (HyperbolicArcsine(found.Tangent()) - _constant) / _power))};
  }

 private:
  Figure _figure;
  double _power;
  double _constant;
  double _radius;
  Turn _origin{0, 1};
};

}  // namespace irs::geo
