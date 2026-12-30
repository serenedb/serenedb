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
#include <concepts>
#include <cstddef>
#include <limits>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/uhugeint_t.hpp"

namespace duckdb {

template<typename T>
inline constexpr auto kPowersOfTen = [] {
  constexpr size_t kCount = [] {
    if constexpr (std::integral<T>) {
      return std::numeric_limits<T>::digits10 + 1;
    } else {
      return 39;
    }
  }();
  std::array<T, kCount> powers;
  unsigned __int128 power = 1;
  for (auto& value : powers) {
    if constexpr (std::same_as<T, hugeint_t> || std::same_as<T, uhugeint_t>) {
      value = T::FromUint128(power);
    } else {
      value = static_cast<T>(power);
    }
    power *= 10;
  }
  return powers;
}();

template<typename T>
inline constexpr auto kHalfPowersOfTen = [] {
  auto halves = kPowersOfTen<T>;
  for (auto& value : halves) {
    if constexpr (std::same_as<T, hugeint_t> || std::same_as<T, uhugeint_t>) {
      value = T::FromUint128(value.ToUint128() >> 1);
    } else {
      value /= 2;
    }
  }
  return halves;
}();

}  // namespace duckdb
