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

inline float RoundedDown(double value) noexcept {
  constexpr auto kLargest = std::numeric_limits<float>::max();
  if (value > kLargest) {
    return kLargest;
  }
  if (value < -kLargest) {
    return -std::numeric_limits<float>::infinity();
  }
  const auto rounded = static_cast<float>(value);
  return rounded <= value ? rounded : std::nextafter(rounded, -kLargest);
}

inline float RoundedUp(double value) noexcept { return -RoundedDown(-value); }

struct FloatBox {
  static constexpr FloatBox Nothing() noexcept {
    constexpr auto kLargest = std::numeric_limits<float>::max();
    return {kLargest, kLargest, -kLargest, -kLargest};
  }

  static constexpr FloatBox Nowhere() noexcept {
    constexpr auto kInfinity = std::numeric_limits<float>::infinity();
    return {kInfinity, kInfinity, kInfinity, kInfinity};
  }

  bool Meets(const FloatBox& other) const noexcept {
    return !(low_x > other.high_x || high_x < other.low_x ||
             low_y > other.high_y || high_y < other.low_y);
  }

  void Add(const FloatBox& other) noexcept {
    low_x = std::min(other.low_x, low_x);
    low_y = std::min(other.low_y, low_y);
    high_x = std::max(other.high_x, high_x);
    high_y = std::max(other.high_y, high_y);
  }

  FloatBox Grown(double distance) const noexcept {
    return {RoundedDown(low_x - distance), RoundedDown(low_y - distance),
            RoundedUp(high_x + distance), RoundedUp(high_y + distance)};
  }

  float low_x;
  float low_y;
  float high_x;
  float high_y;
};

}  // namespace irs::geo
