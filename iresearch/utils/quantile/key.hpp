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

#include <absl/algorithm/container.h>
#include <absl/numeric/int128.h>

#include <algorithm>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <type_traits>

#include "iresearch/common/hugeint.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::quantile {

enum class ZonedTime : uint64_t {};

template<typename T>
inline constexpr bool kInterpolates = !std::is_same_v<T, ZonedTime>;

template<typename T>
IRS_FORCE_INLINE constexpr auto Bits(T value) noexcept {
  if constexpr (std::is_same_v<T, duckdb::hugeint_t>) {
    return value.ToUint128();
  } else if constexpr (std::is_enum_v<T>) {
    return static_cast<uint64_t>(value);
  } else {
    return static_cast<std::make_unsigned_t<T>>(value);
  }
}

template<typename T, typename U>
IRS_FORCE_INLINE constexpr T FromBits(U bits) noexcept {
  if constexpr (std::is_same_v<T, duckdb::hugeint_t>) {
    return duckdb::hugeint_t::FromUint128(bits);
  } else {
    return static_cast<T>(bits);
  }
}

template<typename T>
IRS_FORCE_INLINE double Distance(T low, T high) noexcept {
  SDB_ASSERT(!(high < low));
  if constexpr (std::floating_point<T>) {
    constexpr double kScale = 0x1p-8;
    constexpr double kShortest = 0x1p-930;
    return std::max(
      static_cast<double>(high) * kScale - static_cast<double>(low) * kScale,
      kShortest);
  } else {
    const auto distance = Bits(high) - Bits(low);
    return static_cast<double>(static_cast<decltype(Bits(high))>(distance));
  }
}

template<typename T>
IRS_FORCE_INLINE T Between(T low, T high, double share) noexcept {
  if constexpr (std::floating_point<T>) {
    return std::clamp(
      static_cast<T>(
        std::lerp(static_cast<double>(low), static_cast<double>(high), share)),
      low, high);
  } else {
    using U = decltype(Bits(low));
    const auto distance = static_cast<U>(Bits(high) - Bits(low));
    const auto offset = std::floor(static_cast<double>(distance) * share + 0.5);
    if (offset >= static_cast<double>(distance)) {
      return high;
    }
    return FromBits<T>(static_cast<U>(Bits(low) + static_cast<U>(offset)));
  }
}

template<typename T>
IRS_FORCE_INLINE T Before(T value) noexcept {
  if constexpr (std::floating_point<T>) {
    return std::nextafter(value, -std::numeric_limits<T>::infinity());
  } else {
    using U = decltype(Bits(value));
    return FromBits<T>(static_cast<U>(Bits(value) - U{1}));
  }
}

template<typename T>
IRS_FORCE_INLINE double ToDouble(T value) noexcept {
  if constexpr (std::is_same_v<T, duckdb::hugeint_t>) {
    return static_cast<double>(value.ToInt128());
  } else {
    return static_cast<double>(value);
  }
}

template<typename T>
IRS_FORCE_INLINE T FromDouble(double value, T min, T max) noexcept {
  if (!(value > ToDouble(min))) {
    return min;
  }
  if (!(value < ToDouble(max))) {
    return max;
  }
  if constexpr (std::floating_point<T>) {
    return static_cast<T>(value);
  } else if constexpr (std::is_same_v<T, duckdb::hugeint_t>) {
    return duckdb::hugeint_t::FromInt128(
      static_cast<absl::int128>(std::floor(value + 0.5)));
  } else {
    return static_cast<T>(std::floor(value + 0.5));
  }
}

template<typename T>
void ExactQuantiles(std::span<T> values, std::span<const float> positions,
                    T* out) {
  SDB_ASSERT(!values.empty());
  constexpr size_t kSelections = 2;
  const auto last = values.size() - 1;
  const bool sorted = positions.size() > kSelections;
  if (sorted) {
    absl::c_sort(values);
  }
  for (const auto position : positions) {
    const auto rank = static_cast<double>(position) * static_cast<double>(last);
    const auto below = std::min(static_cast<size_t>(rank), last);
    const auto share = rank - static_cast<double>(below);
    const auto at = values.begin() + static_cast<ptrdiff_t>(below);
    if (!sorted) {
      absl::c_nth_element(values, at);
    }
    if (below == last || share <= 0) {
      *out++ = *at;
      continue;
    }
    const auto above = sorted ? at[1] : *std::min_element(at + 1, values.end());
    if constexpr (kInterpolates<T>) {
      *out++ = Between(*at, above, share);
    } else {
      *out++ = share < 0.5 ? *at : above;
    }
  }
}

}  // namespace irs::quantile
