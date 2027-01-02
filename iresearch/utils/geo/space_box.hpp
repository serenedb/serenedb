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

#include <array>
#include <cmath>

#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

struct SpacePoint {
  friend SpacePoint operator+(const SpacePoint& a,
                              const SpacePoint& b) noexcept {
    return {a.x + b.x, a.y + b.y, a.z + b.z};
  }
  friend SpacePoint operator-(const SpacePoint& a,
                              const SpacePoint& b) noexcept {
    return {a.x - b.x, a.y - b.y, a.z - b.z};
  }
  friend SpacePoint operator*(double factor, const SpacePoint& a) noexcept {
    return {factor * a.x, factor * a.y, factor * a.z};
  }

  double Dot(const SpacePoint& other) const noexcept {
    return x * other.x + y * other.y + z * other.z;
  }
  SpacePoint Cross(const SpacePoint& other) const noexcept {
    return {y * other.z - z * other.y, z * other.x - x * other.z,
            x * other.y - y * other.x};
  }
  double Length() const noexcept { return std::sqrt(Dot(*this)); }

  friend bool operator==(const SpacePoint&,
                         const SpacePoint&) noexcept = default;

  double x;
  double y;
  double z;

  static constexpr std::array<double SpacePoint::*, 3> kAxes{
    &SpacePoint::x, &SpacePoint::y, &SpacePoint::z};
};

using SpaceBox = AxisBox<SpacePoint>;

}  // namespace irs::geo
