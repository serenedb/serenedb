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

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

struct ByteSet {
  IRS_FORCE_INLINE void Add(byte_type b) noexcept {
    words[b >> 6] |= uint64_t{1} << (b & 63);
  }
  IRS_FORCE_INLINE bool Contains(byte_type b) const noexcept {
    return ((words[b >> 6] >> (b & 63)) & 1) != 0;
  }

  alignas(16) std::array<uint64_t, 4> words{};
};

inline void AddAll(ByteSet& to, const ByteSet& from) noexcept {
  for (size_t i = 0; i != to.words.size(); ++i) {
    to.words[i] |= from.words[i];
  }
}

inline void KeepCommon(ByteSet& to, const ByteSet& from) noexcept {
  for (size_t i = 0; i != to.words.size(); ++i) {
    to.words[i] &= from.words[i];
  }
}

inline void AddBytes(ByteSet& to, bytes_view bytes) noexcept {
  for (const auto b : bytes) {
    to.Add(b);
  }
}

struct KeyBytes {
  ByteSet required;
  ByteSet dead{
    .words = {~uint64_t{0}, ~uint64_t{0}, ~uint64_t{0}, ~uint64_t{0}}};
};

inline void Join(KeyBytes& to, const KeyBytes& from) noexcept {
  AddAll(to.required, from.required);
  AddAll(to.dead, from.dead);
}

IRS_FORCE_INLINE inline uint32_t ClassifyByteSet16(
  const byte_type* block, const ByteSet& set) noexcept {
  constexpr simd::U8x16 kBits = {1, 2, 4, 8, 16, 32, 64, 128,
                                 1, 2, 4, 8, 16, 32, 64, 128};
  const auto bytes = simd::Load<simd::U8x16>(block);
  const auto table = std::bit_cast<std::array<simd::U8x16, 2>>(set.words);
  const auto at = (bytes >> 3) & 0x0F;
  const auto upper =
    std::bit_cast<simd::U8x16>(std::bit_cast<simd::I8x16>(bytes) < 0);
  const auto rows = (simd::Lookup16(table[1], at) & upper) |
                    (simd::Lookup16(table[0], at) & ~upper);
  const auto bits = simd::Lookup16(kBits, bytes & 0x0F);
  return simd::MoveMask((rows & bits) == bits);
}

}  // namespace irs
