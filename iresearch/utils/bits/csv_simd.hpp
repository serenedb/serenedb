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
  CsvVector() : bytes{} {}
  explicit CsvVector(const char* block)
    : bytes{irs::simd::Load<irs::simd::U8x64>(block)} {}

  void Merge(const CsvVector& other) { bytes |= other.bytes; }
  void MergeEqual(const CsvVector& block, char byte) {
    bytes |= std::bit_cast<irs::simd::U8x64>(block.Is(byte));
  }

  bool Any() const {
    const auto halves = irs::simd::Halves(bytes);
    return AnyByte(halves[0] | halves[1]);
  }

  uint64_t Equal(char byte) const { return irs::simd::MoveMask(Is(byte)); }

  template<typename... BYTES>
  uint64_t EqualAny(BYTES... needles) const {
    return irs::simd::MoveMask((Is(needles) | ...));
  }

  template<typename... BYTES>
  bool ContainsAny(BYTES... needles) const {
    const auto hits = [&](const irs::simd::U8x32& half) IRS_FORCE_INLINE {
      return ((half == static_cast<uint8_t>(needles)) | ...);
    };
    const auto halves = irs::simd::Halves(bytes);
    return AnyByte(hits(halves[0]) | hits(halves[1]));
  }

  uint64_t NonAscii() const {
    return irs::simd::MoveMask(std::bit_cast<irs::simd::I8x64>(bytes) < 0);
  }

  bool HasNonAscii() const { return irs::simd::AnyHighBit(bytes); }

  uint64_t Lookup(const uint8_t* low_nibbles,
                  const uint8_t* high_nibbles) const {
    using irs::simd::U8x16;
    const auto by_low = irs::simd::Lookup16(irs::simd::Load<U8x16>(low_nibbles),
                                            bytes & uint8_t{0x0F});
    const auto by_high =
      irs::simd::Lookup16(irs::simd::Load<U8x16>(high_nibbles), bytes >> 4);
    return irs::simd::MoveMask((by_low & by_high) != 0);
  }

  template<typename V>
  static IRS_FORCE_INLINE bool AnyByte(const V& half) {
#if defined(__AVX2__)
    const auto bits = std::bit_cast<__m256i>(half);
    return !_mm256_testz_si256(bits, bits);
#else
    return irs::simd::AnyLane(half);
#endif
  }

  IRS_FORCE_INLINE irs::simd::I8x64 Is(char byte) const {
    return bytes == static_cast<uint8_t>(byte);
  }

  irs::simd::U8x64 bytes;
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
