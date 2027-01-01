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

inline constexpr auto kFourRuns = [] {
  std::array<std::array<uint32_t, 8>, 8> lanes{};
  for (uint32_t mask = 0; mask != lanes.size(); ++mask) {
    uint32_t run = 0;
    for (uint32_t row = 0; row != 4; ++row) {
      run += row == 0 ? 0 : mask >> (row - 1) & 1;
      lanes[mask][2 * row] = 2 * run;
      lanes[mask][2 * row + 1] = 2 * run + 1;
    }
  }
  return lanes;
}();

template<typename U>
IRS_FORCE_INLINE void ExpandEight(const U* values, size_t starts,
                                  U* out) noexcept {
  using simd::U8x16;
  const uint64_t runs = kRunsInByte[starts];
  if constexpr (sizeof(U) == 1) {
    const auto from = simd::Load<U8x16>(values);
    const auto eight = std::bit_cast<simd::U64x2>(
      simd::Lookup16(from, std::bit_cast<U8x16>(simd::U64x2{runs, 0})));
    const uint64_t lanes = eight[0];
    std::memcpy(out, &lanes, sizeof(lanes));
  } else if constexpr (sizeof(U) == 2) {
    const auto wide = __builtin_convertvector(std::bit_cast<simd::U8x8>(runs),
                                              simd::Vec<uint16_t, 8>);
    const auto bytes = std::bit_cast<U8x16>(
      static_cast<simd::Vec<uint16_t, 8>>(wide * 0x0202 + 0x0100));
    const auto near = simd::Lookup16(simd::Load<U8x16>(values), bytes);
    const auto far = simd::Lookup16(simd::Load<U8x16>(values + 8), bytes);
    const auto beyond = std::bit_cast<simd::Vec<uint16_t, 8>>(wide > 7);
    const auto lanes = (std::bit_cast<simd::Vec<uint16_t, 8>>(near) & ~beyond) |
                       (std::bit_cast<simd::Vec<uint16_t, 8>>(far) & beyond);
    simd::Store(out, lanes);
  } else if constexpr (sizeof(U) == 4) {
    const auto index =
      __builtin_convertvector(std::bit_cast<simd::U8x8>(runs), simd::U32x8);
    const auto near = simd::Load<simd::U32x8>(values);
    const auto last = simd::U32x8{} + static_cast<uint32_t>(values[8]);
    const auto beyond = std::bit_cast<simd::U32x8>(index > 7);
    simd::Store(out,
                (simd::Permute(near, index & 7) & ~beyond) | (last & beyond));
  } else {
#pragma clang loop unroll(full)
    for (size_t four = 0; four != 2; ++four) {
      const auto lanes =
        simd::Load<simd::U32x8>(kFourRuns[starts >> (4 * four + 1) & 7].data());
      const auto from =
        simd::Load<simd::U32x8>(values + (runs >> 32 * four & 0xFF));
      simd::Store(out + 4 * four, simd::Permute(from, lanes));
    }
  }
}

inline constexpr size_t kFillRows = 4;

template<typename U>
void FillRuns(const uint16_t* starts, const U* values, size_t count,
              size_t rows, U* IRS_RESTRICT out) noexcept {
  constexpr size_t kStep = std::max<size_t>(16, 32 / sizeof(U));
  size_t from = 0;
  size_t run = 0;
  for (; run != count && starts[run] + kStep <= rows; ++run) {
    const size_t to = starts[run];
    const U value = values[run];
    for (size_t at = from; at < to; at += kStep) {
      std::fill_n(out + at, kStep, value);
    }
    from = to;
  }
  for (; run <= count; ++run) {
    const size_t to = run == count ? rows : starts[run];
    std::fill(out + from, out + to, values[run]);
    from = to;
  }
}

template<typename U>
void ExpandRuns(const uint64_t* mask, const U* values, size_t rows,
                U* out) noexcept {
  size_t row = 0;
  for (; row + 8 <= rows; row += 8) {
    const size_t starts = mask[row / 64] >> row % 64 & 0xFF;
    ExpandEight(values, starts, out + row);
    values += std::popcount(starts);
  }
  for (; row != rows; ++row) {
    values += mask[row / 64] >> row % 64 & 1;
    out[row] = *values;
  }
}

template<typename U>
IRS_FORCE_INLINE uint64_t Differences(const U* a, const U* b,
                                      size_t count) noexcept {
  using Lanes = simd::Vec<U, 64>;
  if (count == 64) {
    return simd::MoveMask(simd::Load<Lanes>(a) != simd::Load<Lanes>(b));
  }
  uint64_t word = 0;
  for (size_t i = 0; i != count; ++i) {
    word |= uint64_t{a[i] != b[i]} << i;
  }
  return word;
}

}  // namespace irs::encoding
