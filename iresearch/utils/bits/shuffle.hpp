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
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs {
namespace shuffle {

using simd::U8x16;

template<size_t N>
using Vectors = std::array<U8x16, N>;

template<size_t kBytes>
using Word = std::conditional_t<
  kBytes == 1, uint8_t,
  std::conditional_t<kBytes == 2, uint16_t,
                     std::conditional_t<kBytes == 4, uint32_t, uint64_t>>>;

inline constexpr std::array<uint8_t, 4> kWidths{1, 2, 4, 8};

struct WidthAxis : ArrayAxis<kWidths> {
  template<uint8_t K, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    return std::forward<F>(f).template operator()<size_t{K}>();
  }
};

inline U8x16 EvenBytes(U8x16 a, U8x16 b) noexcept {
  return __builtin_shufflevector(a, b, 0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20,
                                 22, 24, 26, 28, 30);
}

inline U8x16 OddBytes(U8x16 a, U8x16 b) noexcept {
  return __builtin_shufflevector(a, b, 1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21,
                                 23, 25, 27, 29, 31);
}

template<size_t kWidth>
IRS_FORCE_INLINE Vectors<kWidth> Split(const Vectors<kWidth>& items) noexcept {
  if constexpr (kWidth == 1) {
    return items;
  } else {
    constexpr size_t kHalf = kWidth / 2;
    Vectors<kHalf> even;
    Vectors<kHalf> odd;
    for (size_t k = 0; k < kHalf; ++k) {
      even[k] = EvenBytes(items[2 * k], items[2 * k + 1]);
      odd[k] = OddBytes(items[2 * k], items[2 * k + 1]);
    }
    even = Split<kHalf>(even);
    odd = Split<kHalf>(odd);
    Vectors<kWidth> lanes;
    for (size_t k = 0; k < kHalf; ++k) {
      lanes[2 * k] = even[k];
      lanes[2 * k + 1] = odd[k];
    }
    return lanes;
  }
}

template<size_t kWidth>
IRS_FORCE_INLINE Vectors<kWidth> Join(const uint8_t* in, size_t lane,
                                      size_t i) noexcept {
  if constexpr (kWidth == 1) {
    Vectors<1> items;
    std::memcpy(&items, in + i, sizeof(items));
    return items;
  } else {
    constexpr size_t kHalf = kWidth / 2;
    using Unit = Word<kHalf>;
    const auto low = Join<kHalf>(in, lane, i);
    const auto high = Join<kHalf>(in + kHalf * lane, lane, i);
    Vectors<kWidth> items;
    for (size_t k = 0; k < kHalf; ++k) {
      items[2 * k] = simd::ZipInHalves<Unit, false>(low[k], high[k]);
      items[2 * k + 1] = simd::ZipInHalves<Unit, true>(low[k], high[k]);
    }
    return items;
  }
}

}  // namespace shuffle

inline void ShuffleBytes(const uint8_t* in, size_t lane, size_t count,
                         uint8_t width, uint8_t* out) noexcept {
  const size_t whole = count / 16 * 16;
  Resolve<shuffle::WidthAxis>(width, [&]<size_t kWidth> IRS_FORCE_INLINE {
    for (size_t i = 0; i != whole; i += 16) {
      shuffle::Vectors<kWidth> items;
      std::memcpy(&items, in + kWidth * i, sizeof(items));
      const auto lanes = shuffle::Split<kWidth>(items);
      for (size_t byte = 0; byte != kWidth; ++byte) {
        std::memcpy(out + byte * lane + i, &lanes[byte], sizeof(lanes[byte]));
      }
    }
  });
  for (size_t i = whole; i != count; ++i) {
    for (size_t byte = 0; byte != width; ++byte) {
      out[byte * lane + i] = in[i * width + byte];
    }
  }
}

inline void UnshuffleBytes(const uint8_t* in, size_t lane, size_t count,
                           uint8_t width, uint8_t* out) noexcept {
  const size_t whole = count / 16 * 16;
  Resolve<shuffle::WidthAxis>(width, [&]<size_t kWidth> IRS_FORCE_INLINE {
    for (size_t i = 0; i != whole; i += 16) {
      const auto items = shuffle::Join<kWidth>(in, lane, i);
      std::memcpy(out + kWidth * i, &items, sizeof(items));
    }
  });
  for (size_t byte = 0; byte != width; ++byte) {
    const auto* const bytes = in + byte * lane;
    for (size_t i = whole; i != count; ++i) {
      out[i * width + byte] = bytes[i];
    }
  }
}

}  // namespace irs
