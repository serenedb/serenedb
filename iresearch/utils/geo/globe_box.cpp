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

#include "iresearch/utils/geo/globe_box.hpp"

#include <algorithm>
#include <array>
#include <cmath>

#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/geo/spheroid.hpp"

namespace irs::geo {
namespace {

struct Interval {
  double low;
  double high;
};

Interval CosinesOf(double from, double to) noexcept {
  const auto [low, high] =
    std::minmax({Direction::OfDegrees(from).cos, Direction::OfDegrees(to).cos});
  const auto passes = [&](double degrees) {
    return degrees + std::ceil((from - degrees) / kFullCircle) * kFullCircle <=
           to;
  };
  return {passes(kFullCircle / 2) ? -1 : low, passes(0) ? 1 : high};
}

Interval Scaled(const Interval& interval, const Interval& factors) noexcept {
  return {interval.low * (interval.low < 0 ? factors.high : factors.low),
          interval.high * (interval.high < 0 ? factors.low : factors.high)};
}

FloatBox<3> Rounded(const std::array<Interval, 3>& sides,
                    double slack) noexcept {
  FloatBox<3> box;
  for (size_t axis = 0; axis != sides.size(); ++axis) {
    box.low[axis] = RoundedDown(sides[axis].low - slack);
    box.high[axis] = RoundedUp(sides[axis].high + slack);
  }
  return box;
}

}  // namespace

FloatBox<3> BoxInSpace(const S2Point& point) noexcept {
  return Rounded(
    {{{point.x(), point.x()}, {point.y(), point.y()}, {point.z(), point.z()}}},
    0);
}

FloatBox<3> BoxInSpace(const duckdb::GeometryExtent& on_sphere) noexcept {
  constexpr double kQuarterTurn = kFullCircle / 4;
  constexpr double kSlack = 1e-10;
  const auto west = on_sphere.x_min;
  const auto east =
    on_sphere.x_max + (on_sphere.x_max < west ? kFullCircle : 0);
  const auto widths = CosinesOf(on_sphere.y_min, on_sphere.y_max);
  return Rounded(
    {{Scaled(CosinesOf(west, east), widths),
      Scaled(CosinesOf(west - kQuarterTurn, east - kQuarterTurn), widths),
      {Direction::OfDegrees(on_sphere.y_min).sin,
       Direction::OfDegrees(on_sphere.y_max).sin}}},
    kSlack);
}

}  // namespace irs::geo
