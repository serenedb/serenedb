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
#include <cstddef>
#include <type_traits>

#include "iresearch/utils/compiler.hpp"

namespace irs {

template<typename T, typename ValueAt>
IRS_FORCE_INLINE void ExtendMinMax(T& lowest, T& highest, size_t count,
                                   ValueAt&& value_at) {
  if constexpr (std::is_floating_point_v<T>) {
    constexpr size_t kLanes = 8;
    T lo[kLanes];
    T hi[kLanes];
    std::fill_n(lo, kLanes, lowest);
    std::fill_n(hi, kLanes, highest);
    size_t i = 0;
    for (; i + kLanes <= count; i += kLanes) {
      for (size_t k = 0; k < kLanes; ++k) {
        const T value = value_at(i + k);
        lo[k] = value < lo[k] ? value : lo[k];
        hi[k] = value > hi[k] ? value : hi[k];
      }
    }
    for (; i < count; ++i) {
      const T value = value_at(i);
      lo[0] = value < lo[0] ? value : lo[0];
      hi[0] = value > hi[0] ? value : hi[0];
    }
    for (size_t k = 1; k < kLanes; ++k) {
      lo[0] = lo[k] < lo[0] ? lo[k] : lo[0];
      hi[0] = hi[k] > hi[0] ? hi[k] : hi[0];
    }
    lowest = lo[0];
    highest = hi[0];
  } else {
    T lo = lowest;
    T hi = highest;
    for (size_t i = 0; i < count; ++i) {
      const T& value = value_at(i);
      if constexpr (std::is_arithmetic_v<T>) {
        lo = value < lo ? value : lo;
        hi = hi < value ? value : hi;
      } else {
        if (value < lo) [[unlikely]] {
          lo = value;
        }
        if (hi < value) [[unlikely]] {
          hi = value;
        }
      }
    }
    lowest = lo;
    highest = hi;
  }
}

}  // namespace irs
