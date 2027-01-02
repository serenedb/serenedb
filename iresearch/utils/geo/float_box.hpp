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
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace irs::geo {

inline float RoundedDown(double value) noexcept {
  const auto rounded = static_cast<float>(value);
  const auto bits = std::bit_cast<int32_t>(rounded);
  const auto below = bits - ((bits >> 31) | 1);
  return rounded <= value ? rounded : std::bit_cast<float>(below);
}

inline float RoundedUp(double value) noexcept { return -RoundedDown(-value); }

template<size_t Axes>
struct FloatBox {
  static constexpr auto kInfinity = std::numeric_limits<float>::infinity();

  static consteval FloatBox Of(float low, float high) noexcept {
    FloatBox box;
    box.low.fill(low);
    box.high.fill(high);
    return box;
  }
  static consteval FloatBox Nothing() noexcept {
    return Of(kInfinity, -kInfinity);
  }
  static consteval FloatBox Everything() noexcept {
    return Of(-kInfinity, kInfinity);
  }
  static consteval FloatBox Nowhere() noexcept {
    return Of(kInfinity, kInfinity);
  }

  bool IsFinite() const noexcept {
    bool finite = true;
    for (size_t axis = 0; axis != Axes; ++axis) {
      finite &= low[axis] > -kInfinity && high[axis] < kInfinity;
    }
    return finite;
  }

  void Add(const FloatBox& other) noexcept {
    for (size_t axis = 0; axis != Axes; ++axis) {
      low[axis] = std::min(other.low[axis], low[axis]);
      high[axis] = std::max(other.high[axis], high[axis]);
    }
  }

  FloatBox Grown(double distance) const noexcept {
    FloatBox grown;
    for (size_t axis = 0; axis != Axes; ++axis) {
      grown.low[axis] = RoundedDown(low[axis] - distance);
      grown.high[axis] = RoundedUp(high[axis] + distance);
    }
    return grown;
  }

  std::array<float, Axes> low;
  std::array<float, Axes> high;
};

}  // namespace irs::geo
