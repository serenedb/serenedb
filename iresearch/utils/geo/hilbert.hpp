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
#include <cmath>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace irs::geo {

template<typename Code>
constexpr Code SpreadBits(Code bits) noexcept {
  const auto spread = [&](uint32_t shift, uint64_t kept) {
    bits = (bits | (bits << shift)) & static_cast<Code>(kept);
  };
  if constexpr (sizeof(Code) == sizeof(uint64_t)) {
    spread(16, 0x0000FFFF0000FFFF);
  }
  spread(8, 0x00FF00FF00FF00FF);
  spread(4, 0x0F0F0F0F0F0F0F0F);
  spread(2, 0x3333333333333333);
  spread(1, 0x5555555555555555);
  return bits;
}

// The algorithm of https://github.com/rawrunprotected/hilbert_curves, which is
// in the public domain.
template<typename Cell>
constexpr auto HilbertCode(Cell column, Cell row) noexcept {
  static_assert(std::is_same_v<Cell, uint16_t> ||
                std::is_same_v<Cell, uint32_t>);
  using Code =
    std::conditional_t<std::is_same_v<Cell, uint16_t>, uint32_t, uint64_t>;
  constexpr Code kAll = std::numeric_limits<Cell>::max();
  const Code x = column;
  const Code y = row;
  Code a = x ^ y;
  Code b = kAll ^ a;
  Code c = kAll ^ (x | y);
  Code d = x & (y ^ kAll);
  Code next_a = a | (b >> 1);
  Code next_b = (a >> 1) ^ a;
  Code next_c = ((c >> 1) ^ (b & (d >> 1))) ^ c;
  Code next_d = ((a & (c >> 1)) ^ (d >> 1)) ^ d;
  for (uint32_t shift = 2; shift != std::numeric_limits<Cell>::digits;
       shift *= 2) {
    a = next_a;
    b = next_b;
    c = next_c;
    d = next_d;
    next_a = (a & (a >> shift)) ^ (b & (b >> shift));
    next_b = (a & (b >> shift)) ^ (b & ((a ^ b) >> shift));
    next_c ^= (a & (c >> shift)) ^ (b & (d >> shift));
    next_d ^= (b & (c >> shift)) ^ ((a ^ b) & (d >> shift));
  }
  a = next_c ^ (next_c >> 1);
  b = next_d ^ (next_d >> 1);
  const auto low = x ^ y;
  const auto high = b | (kAll ^ (low | a));
  return static_cast<Code>((SpreadBits(high) << 1) | SpreadBits(low));
}

inline uint16_t HilbertCell(float value) noexcept {
  if (std::isnan(value)) {
    return std::numeric_limits<uint16_t>::max();
  }
  const auto bits = std::bit_cast<uint32_t>(value);
  constexpr uint32_t kSign = 0x80000000;
  return static_cast<uint16_t>((bits & kSign ? ~bits : bits | kSign) >> 16);
}

template<typename Cell = uint16_t>
constexpr double HilbertScale(double low, double high) noexcept {
  return high > low ? std::numeric_limits<Cell>::max() / (high - low) : 0;
}

}  // namespace irs::geo
