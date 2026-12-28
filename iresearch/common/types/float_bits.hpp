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

#include <bit>
#include <cstdint>
#include <type_traits>
#include <utility>

#include "iresearch/common/limits.hpp"

namespace duckdb {

template<typename T>
struct FloatBits {
  static_assert(std::is_floating_point_v<T>);

  std::conditional_t<sizeof(T) == sizeof(uint32_t), uint32_t, uint64_t> bits;

  explicit operator T() const { return std::bit_cast<T>(bits); }
  bool operator==(const FloatBits& other) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const FloatBits& value) {
    return H::combine(std::move(state), value.bits);
  }
};

template<typename T>
struct NumericLimits<FloatBits<T>> : NumericLimits<T> {};

}  // namespace duckdb
