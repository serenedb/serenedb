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
#include <bit>
#include <cstddef>
#include <cstdint>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs::encoding {

inline constexpr auto kRunsInByte = [] {
  std::array<uint64_t, 256> runs{};
  for (size_t mask = 0; mask != runs.size(); ++mask) {
    uint64_t count = 0;
    for (unsigned i = 0; i != 8; ++i) {
      count += mask >> i & 1;
      runs[mask] |= count << 8 * i;
    }
  }
  return runs;
}();

template<typename U>
IRS_FORCE_INLINE void ExpandEight(const U* values, uint64_t runs,
                                  U* out) noexcept {
  using simd::U8x16;
  if constexpr (sizeof(U) == 1) {
    const auto from = simd::Load<U8x16>(values);
    const auto eight = std::bit_cast<simd::U64x2>(simd::Lookup16(
      from, std::bit_cast<U8x16>(simd::U64x2{runs, 0})));
    const uint64_t lanes = eight[0];
    std::memcpy(out, &lanes, sizeof(lanes));
  } else if constexpr (sizeof(U) == 2) {
    const auto wide = __builtin_convertvector(
      std::bit_cast<simd::U8x8>(runs), simd::Vec<uint16_t, 8>);
    const auto bytes = std::bit_cast<U8x16>(
      static_cast<simd::Vec<uint16_t, 8>>(wide * 0x0202 + 0x0100));
    const auto near =
      simd::Lookup16(simd::Load<U8x16>(values), bytes);
    const auto far =
      simd::Lookup16(simd::Load<U8x16>(values + 8), bytes);
    const auto beyond = std::bit_cast<simd::Vec<uint16_t, 8>>(wide > 7);
    const auto lanes =
      (std::bit_cast<simd::Vec<uint16_t, 8>>(near) & ~beyond) |
      (std::bit_cast<simd::Vec<uint16_t, 8>>(far) & beyond);
    simd::Store(out, lanes);
  } else if constexpr (sizeof(U) == 4) {
    const auto index =
      __builtin_convertvector(std::bit_cast<simd::U8x8>(runs), simd::U32x8);
    const auto near = simd::Load<simd::U32x8>(values);
    const auto last = simd::U32x8{} + static_cast<uint32_t>(values[8]);
    const auto beyond = std::bit_cast<simd::U32x8>(index > 7);
    simd::Store(out, (simd::Permute(near, index & 7) & ~beyond) |
                       (last & beyond));
  } else {
    for (size_t i = 0; i != 8; ++i) {
      out[i] = values[runs >> 8 * i & 0xFF];
    }
  }
}

template<typename U>
void ExpandRuns(const uint64_t* mask, const U* values, size_t rows,
                U* out) noexcept {
  size_t row = 0;
  for (; row + 8 <= rows; row += 8) {
    const size_t starts = mask[row / 64] >> row % 64 & 0xFF;
    ExpandEight(values, kRunsInByte[starts], out + row);
    values += std::popcount(starts);
  }
  for (; row != rows; ++row) {
    values += mask[row / 64] >> row % 64 & 1;
    out[row] = *values;
  }
}

}  // namespace irs::encoding
