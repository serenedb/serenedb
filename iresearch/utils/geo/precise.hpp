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

#include <cmath>

#pragma float_control(push)
#pragma clang fp contract(off)

namespace irs::geo {

struct Precise {
  static Precise Sum(double left, double right) noexcept {
    const auto sum = left + right;
    const auto part = sum - left;
    return {sum, (left - (sum - part)) + (right - part)};
  }

  static Precise Difference(double left, double right) noexcept {
    return Sum(left, -right);
  }

  static Precise Ordered(double high, double low) noexcept {
    const auto sum = high + low;
    return {sum, low - (sum - high)};
  }

  friend Precise operator+(const Precise& left, const Precise& right) noexcept {
    const auto high = Sum(left.high, right.high);
    const auto low = Sum(left.low, right.low);
    const auto rough = Ordered(high.high, high.low + low.high);
    return Ordered(rough.high, rough.low + low.low);
  }

  friend Precise operator-(const Precise& left, const Precise& right) noexcept {
    return left + Precise{-right.high, -right.low};
  }

  friend Precise operator*(const Precise& left, const Precise& right) noexcept {
    const auto product = left.high * right.high;
    const auto rest = std::fma(left.high, right.high, -product);
    return Ordered(product,
                   rest + (left.high * right.low + left.low * right.high));
  }

  friend Precise operator/(const Precise& left, const Precise& right) noexcept {
    const auto first = left.high / right.high;
    const auto rest = left - right * Precise{first, 0};
    const auto second = rest.high / right.high;
    const auto last = rest - right * Precise{second, 0};
    return Ordered(first, second) + Precise{last.high / right.high, 0};
  }

  double high;
  double low;
};

}  // namespace irs::geo

#pragma float_control(pop)
