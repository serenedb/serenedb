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

namespace irs::geo {

constexpr uint32_t SpreadBits(uint32_t bits) noexcept {
  bits = (bits | (bits << 8)) & 0x00FF00FF;
  bits = (bits | (bits << 4)) & 0x0F0F0F0F;
  bits = (bits | (bits << 2)) & 0x33333333;
  return (bits | (bits << 1)) & 0x55555555;
}

// The algorithm of https://github.com/rawrunprotected/hilbert_curves, which is
// in the public domain.
constexpr uint32_t HilbertCode(uint16_t column, uint16_t row) noexcept {
  constexpr uint32_t kAll = 0xFFFF;
  const uint32_t x = column;
  const uint32_t y = row;
  uint32_t a = x ^ y;
  uint32_t b = kAll ^ a;
  uint32_t c = kAll ^ (x | y);
  uint32_t d = x & (y ^ kAll);
  uint32_t next_a = a | (b >> 1);
  uint32_t next_b = (a >> 1) ^ a;
  uint32_t next_c = ((c >> 1) ^ (b & (d >> 1))) ^ c;
  uint32_t next_d = ((a & (c >> 1)) ^ (d >> 1)) ^ d;
  for (const uint32_t shift : {2, 4, 8}) {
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
  return (SpreadBits(high) << 1) | SpreadBits(low);
}

inline uint16_t HilbertCell(float value) noexcept {
  if (std::isnan(value)) {
    return std::numeric_limits<uint16_t>::max();
  }
  const auto bits = std::bit_cast<uint32_t>(value);
  constexpr uint32_t kSign = 0x80000000;
  return static_cast<uint16_t>((bits & kSign ? ~bits : bits | kSign) >> 16);
}

constexpr double HilbertScale(double low, double high) noexcept {
  return high > low ? std::numeric_limits<uint16_t>::max() / (high - low) : 0;
}

}  // namespace irs::geo
