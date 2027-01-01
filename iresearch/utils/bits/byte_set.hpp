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
#include <optional>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

struct ByteSet {
  IRS_FORCE_INLINE constexpr void Add(byte_type b) noexcept {
    words[b >> 6] |= uint64_t{1} << (b & 63);
  }
  constexpr void AddRange(byte_type first, byte_type last) noexcept {
    for (uint32_t b = first; b <= last; ++b) {
      Add(static_cast<byte_type>(b));
    }
  }
  IRS_FORCE_INLINE constexpr bool Contains(byte_type b) const noexcept {
    return ((words[b >> 6] >> (b & 63)) & 1) != 0;
  }

  alignas(16) std::array<uint64_t, 4> words{};
};

constexpr void AddBytes(ByteSet& to, bytes_view bytes) noexcept {
  for (const auto b : bytes) {
    to.Add(b);
  }
}

template<typename Bytes>
IRS_FORCE_INLINE inline Bytes LookupNibbles(
  const std::array<byte_type, 16>& low, const std::array<byte_type, 16>& high,
  Bytes bytes) noexcept {
  return simd::Lookup16(simd::Load<simd::U8x16>(low.data()),
                        bytes & uint8_t{0x0F}) &
         simd::Lookup16(simd::Load<simd::U8x16>(high.data()), bytes >> 4);
}

class ByteClassifier {
 public:
  static constexpr size_t kMaxGroups = 8;

  constexpr ByteClassifier() = default;

  static constexpr std::optional<ByteClassifier> Of(
    const ByteSet& set) noexcept {
    ByteClassifier classifier;
    std::array<uint16_t, kMaxGroups> groups{};
    size_t count = 0;
    for (size_t high = 0; high != classifier._high.size(); ++high) {
      const auto lows =
        static_cast<uint16_t>(set.words[high / 4] >> (high % 4 * 16));
      if (lows == 0) {
        continue;
      }
      size_t group = 0;
      while (group != count && groups[group] != lows) {
        ++group;
      }
      if (group == kMaxGroups) {
        return std::nullopt;
      }
      const auto bit = static_cast<byte_type>(1U << group);
      if (group == count) {
        groups[count++] = lows;
        for (size_t low = 0; low != classifier._low.size(); ++low) {
          if (((lows >> low) & 1) != 0) {
            classifier._low[low] |= bit;
          }
        }
      }
      classifier._high[high] = bit;
    }
    return classifier;
  }

  static constexpr std::optional<ByteClassifier> Of(bytes_view bytes) noexcept {
    ByteSet set;
    AddBytes(set, bytes);
    return Of(set);
  }

  template<typename Bytes>
  IRS_FORCE_INLINE Bytes Hits(Bytes bytes) const noexcept {
    return LookupNibbles(_low, _high, bytes);
  }

 private:
  alignas(16) std::array<byte_type, 16> _low{};
  alignas(16) std::array<byte_type, 16> _high{};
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
