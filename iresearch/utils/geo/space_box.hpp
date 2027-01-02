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
#include <limits>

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

  double x;
  double y;
  double z;
};

struct SpaceBox {
  static constexpr SpaceBox Nothing() noexcept {
    constexpr auto kInfinity = std::numeric_limits<double>::infinity();
    return {{kInfinity, kInfinity, kInfinity},
            {-kInfinity, -kInfinity, -kInfinity}};
  }

  void Add(const SpacePoint& point) noexcept {
    low = {std::min(low.x, point.x), std::min(low.y, point.y),
           std::min(low.z, point.z)};
    high = {std::max(high.x, point.x), std::max(high.y, point.y),
            std::max(high.z, point.z)};
  }

  void Add(const SpaceBox& box) noexcept {
    low = {std::min(low.x, box.low.x), std::min(low.y, box.low.y),
           std::min(low.z, box.low.z)};
    high = {std::max(high.x, box.high.x), std::max(high.y, box.high.y),
            std::max(high.z, box.high.z)};
  }

  SpaceBox Grown(double margin) const noexcept {
    const SpacePoint wide{margin, margin, margin};
    return {low - wide, high + wide};
  }

  double Reach() const noexcept {
    return high.x - low.x + high.y - low.y + high.z - low.z;
  }

  double SquaredDistance(const SpaceBox& other) const noexcept {
    const auto gap = [](double low, double high, double other_low,
                        double other_high) {
      const auto apart = std::max({low - other_high, other_low - high, 0.0});
      return apart * apart;
    };
    return gap(low.x, high.x, other.low.x, other.high.x) +
           gap(low.y, high.y, other.low.y, other.high.y) +
           gap(low.z, high.z, other.low.z, other.high.z);
  }

  double SquaredReach(const SpaceBox& other) const noexcept {
    const auto reach = [](double low, double high, double other_low,
                          double other_high) {
      const auto most = std::max(high - other_low, other_high - low);
      return most * most;
    };
    return reach(low.x, high.x, other.low.x, other.high.x) +
           reach(low.y, high.y, other.low.y, other.high.y) +
           reach(low.z, high.z, other.low.z, other.high.z);
  }

  SpacePoint low;
  SpacePoint high;
};

}  // namespace irs::geo
