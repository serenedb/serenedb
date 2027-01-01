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
#include <cstring>
#include <string_view>

#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/typedefs.hpp"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

namespace duckdb {

static constexpr idx_t CSV_BLOCK_BYTES = 64;

inline uint64_t CsvSpread(uint64_t bit) { return uint64_t(0) - bit; }

struct CsvVector {
#if defined(__AVX2__)
  using Part = irs::simd::U8x32;
#else
  using Part = irs::simd::U8x16;
#endif
  static constexpr size_t kParts = CSV_BLOCK_BYTES / sizeof(Part);
  using Hits = irs::simd::Vec<int8_t, sizeof(Part)>;
  using BlockHits = std::array<Hits, kParts>;

  CsvVector() : parts{} {}
  explicit CsvVector(const char* block) {
    for (size_t i = 0; i < kParts; ++i) {
      parts[i] = irs::simd::Load<Part>(block + i * sizeof(Part));
    }
  }

  void Merge(const CsvVector& other) {
    for (size_t i = 0; i < kParts; ++i) {
      parts[i] |= other.parts[i];
    }
  }

  void MergeEqual(const CsvVector& block, char byte) {
    for (size_t i = 0; i < kParts; ++i) {
      parts[i] |= std::bit_cast<Part>(HitsOf(block.parts[i], byte));
    }
  }

  bool Any() const { return AnyByte(Folded()); }

  uint64_t Equal(char byte) const { return EqualAny(byte); }

  template<typename... BYTES>
  uint64_t EqualAny(BYTES... needles) const {
    return Bits(ForParts([&](const Part& part) IRS_FORCE_INLINE {
      return HitsOf(part, needles...);
    }));
  }

  template<typename... BYTES>
  bool ContainsAny(BYTES... needles) const {
#if defined(__AVX2__)
    return AnyByte(HitsOf(parts[0], needles...) | HitsOf(parts[1], needles...));
#else
    return EqualAny(needles...) != 0;
#endif
  }

  uint64_t NonAscii() const {
#if defined(__AVX2__)
    return Bits(ForParts([](const Part& part) IRS_FORCE_INLINE -> Hits {
      return std::bit_cast<Hits>(part) < 0;
    }));
#else
    return HasNonAscii() ? ~uint64_t{0} : 0;
#endif
  }

  bool HasNonAscii() const { return irs::simd::AnyHighBit(Folded()); }

  uint64_t Lookup(const uint8_t* low_nibbles,
                  const uint8_t* high_nibbles) const {
    using irs::simd::U8x16;
    const auto by_low = irs::simd::Load<U8x16>(low_nibbles);
    const auto by_high = irs::simd::Load<U8x16>(high_nibbles);
    return Bits(ForParts([&](const Part& part) IRS_FORCE_INLINE -> Hits {
      return (irs::simd::Lookup16(by_low, part & uint8_t{0x0F}) &
              irs::simd::Lookup16(by_high, part >> 4)) != 0;
    }));
  }

  template<typename... BYTES>
  static IRS_FORCE_INLINE Hits HitsOf(const Part& part, BYTES... needles) {
    return ((part == static_cast<uint8_t>(needles)) | ...);
  }

  template<typename F>
  IRS_FORCE_INLINE BlockHits ForParts(F&& f) const {
    BlockHits hits;
    for (size_t i = 0; i < kParts; ++i) {
      hits[i] = f(parts[i]);
    }
    return hits;
  }

  IRS_FORCE_INLINE Part Folded() const {
    auto folded = parts[0];
    for (size_t i = 1; i < kParts; ++i) {
      folded |= parts[i];
    }
    return folded;
  }

  static IRS_FORCE_INLINE uint64_t Bits(const BlockHits& hits) {
#if defined(__AVX2__)
    return irs::simd::MoveMask(hits[0]) |
           (uint64_t{irs::simd::MoveMask(hits[1])} << sizeof(Part));
#else
    static constexpr uint8_t kWeights[] = {1, 2, 4, 8, 16, 32, 64, 128,
                                           1, 2, 4, 8, 16, 32, 64, 128};
    const auto weights = vld1q_u8(kWeights);
    const auto weighted = [&](size_t i) IRS_FORCE_INLINE {
      return vandq_u8(std::bit_cast<uint8x16_t>(hits[i]), weights);
    };
    auto sums = vpaddq_u8(vpaddq_u8(weighted(0), weighted(1)),
                          vpaddq_u8(weighted(2), weighted(3)));
    sums = vpaddq_u8(sums, sums);
    return vgetq_lane_u64(vreinterpretq_u64_u8(sums), 0);
#endif
  }

  template<typename V>
  static IRS_FORCE_INLINE bool AnyByte(const V& part) {
#if defined(__AVX2__)
    const auto bits = std::bit_cast<__m256i>(part);
    return !_mm256_testz_si256(bits, bits);
#else
    return vmaxvq_u8(std::bit_cast<uint8x16_t>(part)) != 0;
#endif
  }

  std::array<Part, kParts> parts;
};

inline uint64_t CsvFindEscaped(uint64_t escapes, uint64_t& carry) {
  if (!escapes) {
    const uint64_t escaped = carry;
    carry = 0;
    return escaped;
  }
  constexpr uint64_t ODD_BITS = 0xAAAAAAAAAAAAAAAAULL;
  const uint64_t potential = escapes & ~carry;
  const uint64_t codes = (((potential << 1) | ODD_BITS) - potential) ^ ODD_BITS;
  const uint64_t escaped = codes ^ (escapes | carry);
  carry = (codes & escapes) >> 63;
  return escaped;
}

inline uint64_t BlockMask(idx_t available) {
  return available >= CSV_BLOCK_BYTES ? ~uint64_t(0)
                                      : (uint64_t(1) << available) - 1;
}

inline CsvVector LoadBlock(const char* block, idx_t available) {
  if (available >= CSV_BLOCK_BYTES) {
    return CsvVector(block);
  }
  if (const char* readable = ReadableWithinPage(block, CSV_BLOCK_BYTES)) {
    return CsvVector(readable);
  }
  char padded[CSV_BLOCK_BYTES];
  memset(padded, 0, CSV_BLOCK_BYTES);
  memcpy(padded, block, available);
  return CsvVector(padded);
}

template<typename... BYTES>
idx_t FindLast(std::string_view data, BYTES... bytes) {
  idx_t end = data.size();
  for (; end >= CSV_BLOCK_BYTES; end -= CSV_BLOCK_BYTES) {
    if (const uint64_t hits =
          CsvVector(data.data() + end - CSV_BLOCK_BYTES).EqualAny(bytes...)) {
      return end - 1 - static_cast<idx_t>(std::countl_zero(hits));
    }
  }
  if (end) {
    if (const uint64_t hits =
          LoadBlock(data.data(), end).EqualAny(bytes...) & BlockMask(end)) {
      return CSV_BLOCK_BYTES - 1 - static_cast<idx_t>(std::countl_zero(hits));
    }
  }
  return std::string_view::npos;
}

struct CsvEscapedBlock {
  idx_t offset;
  idx_t available;
  CsvVector vector;
  uint64_t valid;
  uint64_t escapes;
  uint64_t escaped;
};

template<typename VISIT>
void CsvScanEscapedBlocks(const char* data, idx_t size, char escape,
                          uint64_t& escape_carry, VISIT&& visit) {
  for (idx_t offset = 0; offset < size; offset += CSV_BLOCK_BYTES) {
    const idx_t available =
      size - offset < CSV_BLOCK_BYTES ? size - offset : CSV_BLOCK_BYTES;
    const uint64_t valid = BlockMask(available);
    const CsvVector vector = LoadBlock(data + offset, available);
    const uint64_t escapes = vector.Equal(escape) & valid;
    const uint64_t escaped = CsvFindEscaped(escapes, escape_carry);
    if (available < CSV_BLOCK_BYTES) {
      escape_carry = (escaped >> available) & 1;
    }
    if (!visit(CsvEscapedBlock{offset, available, vector, valid, escapes,
                               escaped})) {
      return;
    }
  }
}

}  // namespace duckdb

#pragma clang diagnostic pop
