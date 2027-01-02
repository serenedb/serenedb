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

#include <s2/s2point.h>

#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

class GlobeFrame {
 public:
  GlobeFrame() = default;
  explicit GlobeFrame(const S2Point& center) noexcept;

  const S2Point& Center() const noexcept { return _up; }

  double Up(const S2Point& point) const noexcept { return point.DotProd(_up); }
  Point Across(const S2Point& point) const noexcept {
    return {point.DotProd(_east), point.DotProd(_north)};
  }
  S2Point Back(double up, const Point& across) const noexcept {
    return up * _up + across.x * _east + across.y * _north;
  }

  Point PlaceOf(const S2Point& point) const noexcept {
    const auto up = Up(point);
    const auto across = Across(point);
    return {across.x / up, across.y / up};
  }

 private:
  S2Point _up;
  S2Point _east;
  S2Point _north;
};

}  // namespace irs::geo
