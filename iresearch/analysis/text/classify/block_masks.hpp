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

#include <simdutf.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/common/read_within_page.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::analysis::classify {

inline constexpr size_t kClassifyBlock = 32;

using Block = simd::Vec<uint8_t, kClassifyBlock>;
using Cmp = simd::Vec<int8_t, kClassifyBlock>;

IRS_FORCE_INLINE inline Block Load(const byte_type* block) noexcept {
  return simd::Load<Block>(block);
}

using simd::MoveMask;

IRS_FORCE_INLINE inline uint32_t ClassifyEqBlock(const byte_type* block,
                                                 byte_type target) noexcept {
  return MoveMask(Load(block) == target);
}

IRS_FORCE_INLINE inline uint32_t ClassifyAnyEqBlock(
  const byte_type* block, std::span<const byte_type> targets) noexcept {
  const auto b = Load(block);
  Cmp acc{};
  for (size_t i = 0; i < targets.size(); ++i) {
    acc |= b == targets[i];
  }
  return MoveMask(acc);
}

struct ByteRange {
  byte_type lo;
  byte_type span;
};

IRS_FORCE_INLINE inline uint32_t ClassifyAnyInRangeBlock(
  const byte_type* block, std::span<const ByteRange> ranges) noexcept {
  const auto b = Load(block);
  Cmp acc{};
  for (size_t i = 0; i < ranges.size(); ++i) {
    acc |= (b - ranges[i].lo) <= ranges[i].span;
  }
  return MoveMask(acc);
}

struct NibbleClasses {
  static constexpr size_t kMaxRows = 8;
  static constexpr size_t kClasses = 2;

  IRS_FORCE_INLINE constexpr void Add(byte_type b, size_t cls) noexcept {
    const auto row = static_cast<size_t>(b >> 4);
    auto& bit = row_bits[cls][row];
    if (bit == 0) {
      if (rows == kMaxRows) {
        overflow = true;
        return;
      }
      bit = static_cast<byte_type>(1U << rows++);
      hi[row] |= bit;
      masks[cls] |= bit;
    }
    lo[b & 0x0F] |= bit;
  }

  constexpr bool Blockable() const noexcept { return !overflow; }

  alignas(16) std::array<byte_type, 16> lo{};
  alignas(16) std::array<byte_type, 16> hi{};
  std::array<byte_type, kClasses> masks{};
  std::array<std::array<byte_type, 16>, kClasses> row_bits{};
  size_t rows = 0;
  bool overflow = false;
};

struct PairClasses {
  std::array<byte_type, 16> lead_low{};
  std::array<byte_type, 16> lead_high{};
  std::array<byte_type, 16> next_low{};
  std::array<byte_type, 16> next_high{};
};

template<typename SecondBytes>
constexpr PairClasses BuildPairClasses(SecondBytes second_bytes) {
  struct Rectangle {
    byte_type lead;
    uint16_t high;
    uint16_t low;
  };
  std::array<Rectangle, 21 * 4> rectangles{};
  size_t count = 0;
  for (uint32_t lead = 0xE0; lead <= 0xF4; ++lead) {
    const uint64_t bits = second_bytes(static_cast<byte_type>(lead));
    if (bits == ~uint64_t{0}) {
      continue;
    }
    for (uint32_t high = 0x8; high <= 0xB; ++high) {
      if (const auto low = static_cast<uint16_t>(bits >> ((high - 0x8) * 16));
          low != 0) {
        rectangles[count++] = {static_cast<byte_type>(lead),
                               static_cast<uint16_t>(1U << high), low};
      }
    }
  }
  const auto area = [](uint16_t high, uint16_t low) {
    return std::popcount(high) * std::popcount(low);
  };
  constexpr size_t kBits = 8;
  while (count > kBits) {
    size_t best_i = count;
    size_t best_j = count;
    int best_cost = 0;
    for (size_t i = 0; i < count; ++i) {
      for (size_t j = i + 1; j < count; ++j) {
        const auto& a = rectangles[i];
        const auto& b = rectangles[j];
        if (a.lead != b.lead) {
          continue;
        }
        const int cost = area(a.high | b.high, a.low | b.low) -
                         area(a.high, a.low) - area(b.high, b.low);
        if (best_i == count || cost < best_cost) {
          best_i = i;
          best_j = j;
          best_cost = cost;
        }
      }
    }
    if (best_i == count) {
      return {};
    }
    rectangles[best_i].high |= rectangles[best_j].high;
    rectangles[best_i].low |= rectangles[best_j].low;
    rectangles[best_j] = rectangles[--count];
  }
  PairClasses result;
  for (size_t k = 0; k < count; ++k) {
    const auto bit = static_cast<byte_type>(1U << k);
    const auto& rectangle = rectangles[k];
    result.lead_low[rectangle.lead & 0x0F] |= bit;
    result.lead_high[rectangle.lead >> 4] |= bit;
    for (uint32_t nibble = 0; nibble < 16; ++nibble) {
      if ((rectangle.high >> nibble) & 1) {
        result.next_high[nibble] |= bit;
      }
      if ((rectangle.low >> nibble) & 1) {
        result.next_low[nibble] |= bit;
      }
    }
  }
  return result;
}

IRS_FORCE_INLINE inline Block LookupNibbles(
  const std::array<byte_type, 16>& low, const std::array<byte_type, 16>& high,
  Block bytes) noexcept {
  return simd::Lookup16(simd::Load<simd::U8x16>(low.data()),
                        bytes & uint8_t{0x0F}) &
         simd::Lookup16(simd::Load<simd::U8x16>(high.data()), bytes >> 4);
}

struct ClassMasks {
  uint32_t first;
  uint32_t second;
};

IRS_FORCE_INLINE inline ClassMasks ClassifyNibbleClassesBlock(
  Block block, const NibbleClasses& set) noexcept {
  SDB_ASSERT(set.Blockable());
  const auto classes =
    simd::Lookup16(simd::Load<simd::U8x16>(set.lo.data()), block & 0x0F) &
    simd::Lookup16(simd::Load<simd::U8x16>(set.hi.data()), block >> 4);
  const auto hit = [&](byte_type mask) IRS_FORCE_INLINE {
    return MoveMask((classes & mask) != 0);
  };
  return {hit(set.masks[0]), hit(set.masks[1])};
}

IRS_FORCE_INLINE inline bool IsAsciiShort(const char* data,
                                          size_t size) noexcept {
  SDB_ASSERT(size <= 16);
  uint64_t acc;
  if (size >= 8) {
    uint64_t lo;
    uint64_t hi;
    std::memcpy(&lo, data, sizeof lo);
    std::memcpy(&hi, data + size - 8, sizeof hi);
    acc = lo | hi;
  } else if (size >= 4) {
    uint32_t lo;
    uint32_t hi;
    std::memcpy(&lo, data, sizeof lo);
    std::memcpy(&hi, data + size - 4, sizeof hi);
    acc = uint64_t{lo} | hi;
  } else if (size != 0) {
    acc = static_cast<uint8_t>(data[0]) |
          static_cast<uint8_t>(data[size >> 1]) |
          static_cast<uint8_t>(data[size - 1]);
  } else {
    return true;
  }
  return (acc & UINT64_C(0x8080808080808080)) == 0;
}

IRS_FORCE_INLINE inline bool IsAsciiValue(const char* data,
                                          size_t size) noexcept {
  if (size <= 16) {
    return IsAsciiShort(data, size);
  }
  return simdutf::validate_ascii(data, size);
}

IRS_FORCE_INLINE inline bool IsAsciiEarlyOut(const char* data,
                                             size_t size) noexcept {
  if (size <= 16) {
    return IsAsciiShort(data, size);
  }
  if (size < kClassifyBlock) {
    return IsAsciiShort(data, 16) && IsAsciiShort(data + size - 16, 16);
  }
  const auto* bytes = reinterpret_cast<const byte_type*>(data);
  const auto non_ascii = [&](size_t at) IRS_FORCE_INLINE {
    return MoveMask(std::bit_cast<Cmp>(Load(bytes + at)) < 0) != 0;
  };
  size_t i = 0;
  for (; i + kClassifyBlock <= size; i += kClassifyBlock) {
    if (non_ascii(i)) {
      return false;
    }
  }
  return i == size || !non_ascii(size - kClassifyBlock);
}

template<typename Visitor>
IRS_FORCE_INLINE void VisitSetBits(uint32_t mask, Visitor&& visit) {
  while (mask != 0) {
    visit(static_cast<uint32_t>(std::countr_zero(mask)));
    mask &= mask - 1;
  }
}

inline constexpr Block kLaneIndex = {0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,
                                     11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
                                     22, 23, 24, 25, 26, 27, 28, 29, 30, 31};

IRS_FORCE_INLINE inline Block LoadPadded(const byte_type* data,
                                         size_t size) noexcept {
  SDB_ASSERT(size < kClassifyBlock);
  if (size != 0) {
    if (const char* readable = duckdb::ReadableWithinPage(
          reinterpret_cast<const char*>(data), kClassifyBlock)) {
      return Load(reinterpret_cast<const byte_type*>(readable)) &
             std::bit_cast<Block>(kLaneIndex < static_cast<uint8_t>(size));
    }
  }
  std::array<uint64_t, 4> words{};
  if (size >= 16) {
    std::memcpy(words.data(), data, 16);
    if (size > 16) {
      __uint128_t tail;
      std::memcpy(&tail, data + size - 16, sizeof tail);
      tail >>= 8 * (kClassifyBlock - size);
      std::memcpy(words.data() + 2, &tail, sizeof tail);
    }
  } else if (size >= 8) {
    std::memcpy(words.data(), data, 8);
    if (size > 8) {
      uint64_t tail;
      std::memcpy(&tail, data + size - 8, sizeof tail);
      words[1] = tail >> (8 * (16 - size));
    }
  } else if (size >= 4) {
    uint32_t head;
    uint32_t tail;
    std::memcpy(&head, data, sizeof head);
    std::memcpy(&tail, data + size - 4, sizeof tail);
    words[0] = head | (uint64_t{tail} << (8 * (size - 4)));
  } else if (size != 0) {
    words[0] = uint64_t{data[0]} |
               (uint64_t{data[size >> 1]} << (8 * (size >> 1))) |
               (uint64_t{data[size - 1]} << (8 * (size - 1)));
  }
  return std::bit_cast<Block>(words);
}

IRS_FORCE_INLINE inline uint32_t LowBits(size_t count) noexcept {
  SDB_ASSERT(count < kClassifyBlock);
  return ~(~uint32_t{0} << count);
}

template<typename ClassifyBlock>
IRS_FORCE_INLINE uint32_t ClassifyPadded(const byte_type* data, size_t size,
                                         ClassifyBlock& classify) {
  alignas(kClassifyBlock) byte_type block[kClassifyBlock];
  const Block padded = LoadPadded(data, size);
  std::memcpy(block, &padded, sizeof block);
  return classify(block) & LowBits(size);
}

template<typename ClassifyBlock, typename IsDelim, typename OnDelim>
IRS_FORCE_INLINE void DrainClassified(const byte_type* data, size_t size,
                                      bool use_blocks, ClassifyBlock classify,
                                      IsDelim is_delim, OnDelim on_delim) {
  if (!use_blocks) {
    for (size_t offset = 0; offset < size; ++offset) {
      if (is_delim(data[offset])) {
        on_delim(offset);
      }
    }
    return;
  }
  if (size < kClassifyBlock) {
    VisitSetBits(ClassifyPadded(data, size, classify),
                 [&](uint32_t bit) IRS_FORCE_INLINE { on_delim(bit); });
    return;
  }
  size_t offset = 0;
  for (; size - offset >= kClassifyBlock; offset += kClassifyBlock) {
    VisitSetBits(classify(data + offset), [&](uint32_t bit) IRS_FORCE_INLINE {
      on_delim(offset + bit);
    });
  }
  if (offset == size) {
    return;
  }
  const size_t base = size - kClassifyBlock;
  const uint32_t seen = (uint32_t{1} << (offset - base)) - 1;
  VisitSetBits(classify(data + base) & ~seen,
               [&](uint32_t bit) IRS_FORCE_INLINE { on_delim(base + bit); });
}

IRS_FORCE_INLINE inline size_t SkipAscii(const byte_type* data, size_t size,
                                         size_t pos) noexcept {
  constexpr size_t kBlock = kClassifyBlock;
  const auto high = [&](Block block) IRS_FORCE_INLINE {
    return MoveMask(std::bit_cast<Cmp>(block) < 0) != 0;
  };
  while (
    pos + 4 * kBlock <= size &&
    !high((Load(data + pos) | Load(data + pos + kBlock)) |
          (Load(data + pos + 2 * kBlock) | Load(data + pos + 3 * kBlock)))) {
    pos += 4 * kBlock;
  }
  while (pos + kBlock <= size && !high(Load(data + pos))) {
    pos += kBlock;
  }
  return pos;
}

IRS_FORCE_INLINE inline uint32_t RefinePairs(Block block, const byte_type* at,
                                             size_t remaining,
                                             const PairClasses& pairs,
                                             uint32_t mask) noexcept {
  const auto lead = LookupNibbles(pairs.lead_low, pairs.lead_high, block);
  const uint32_t multi = MoveMask(lead != uint8_t{0});
  if ((mask & multi) == 0) {
    return mask;
  }
  const auto next = LookupNibbles(pairs.next_low, pairs.next_high,
                                  remaining > kClassifyBlock
                                    ? Load(at + 1)
                                    : LoadPadded(at + 1, remaining - 1));
  return (mask & ~multi) | (MoveMask((lead & next) != uint8_t{0}) & mask);
}

template<bool SkipsAscii, bool Refines = false>
class ByteFinder {
 public:
  ByteFinder(const byte_type* data, size_t size, const NibbleClasses& bytes,
             const PairClasses* pairs = nullptr) noexcept
    : _data{data}, _size{size}, _bytes{bytes}, _pairs{pairs} {
    SDB_ASSERT(bytes.Blockable());
    SDB_ASSERT(Refines == (pairs != nullptr));
  }

  IRS_FORCE_INLINE size_t Next(size_t from) noexcept {
    if (from - _base < kClassifyBlock) {
      const uint32_t mask = _mask & (~uint32_t{0} << (from - _base));
      if (mask != 0) {
        return _base + std::countr_zero(mask);
      }
      from = _base + kClassifyBlock;
    }
    while (from + kClassifyBlock <= _size) {
      const auto block = Load(_data + from);
      if constexpr (SkipsAscii) {
        if (MoveMask(std::bit_cast<Cmp>(block) < 0) == 0) {
          from = SkipAscii(_data, _size, from + kClassifyBlock);
          continue;
        }
      }
      if (const uint32_t mask = Classify(block, from); mask != 0) {
        _base = from;
        _mask = mask;
        return from + std::countr_zero(mask);
      }
      from += kClassifyBlock;
    }
    if (from >= _size) {
      return _size;
    }
    const size_t remaining = _size - from;
    _base = from;
    _mask =
      Classify(LoadPadded(_data + from, remaining), from) & LowBits(remaining);
    return _mask != 0 ? from + std::countr_zero(_mask) : _size;
  }

 private:
  IRS_FORCE_INLINE uint32_t Classify(Block block, size_t from) const noexcept {
    const uint32_t mask = ClassifyNibbleClassesBlock(block, _bytes).first;
    if constexpr (Refines) {
      if (mask != 0) {
        return RefinePairs(block, _data + from, _size - from, *_pairs, mask);
      }
    }
    return mask;
  }

  const byte_type* _data;
  size_t _size;
  const NibbleClasses& _bytes;
  const PairClasses* _pairs;
  size_t _base = ~size_t{0} >> 1;
  uint32_t _mask = 0;
};

struct NoProgress {
  static constexpr bool operator()() noexcept { return true; }
};

inline constexpr size_t kBytesPerProgress = 64;

template<typename Progress, typename Pos>
IRS_FORCE_INLINE constexpr bool KeepScanning(Progress& progress, Pos& reported,
                                             const Pos& pos) {
  if constexpr (std::is_same_v<Progress, NoProgress>) {
    return true;
  } else {
    if (pos - reported < kBytesPerProgress) {
      return true;
    }
    reported = pos;
    return progress();
  }
}

template<typename ClassifyBlock, typename OnRun, typename Progress = NoProgress>
IRS_FORCE_INLINE void ForEachRun(const byte_type* data, size_t size,
                                 ClassifyBlock classify, OnRun on_run,
                                 Progress progress = {}) {
  constexpr size_t kBlock = kClassifyBlock;
  constexpr size_t kChunk = 2 * kBlock;
  constexpr uint64_t kAll = ~uint64_t{0};
  bool open = false;
  size_t begin = 0;
  const auto step = [&](uint64_t mask, size_t base, uint64_t carry,
                        uint64_t next_at, uint64_t unseen) IRS_FORCE_INLINE {
    uint64_t starts = mask & ~((mask << 1) | carry) & unseen;
    uint64_t ends = mask & ~((mask >> 1) | next_at) & unseen;
    if ((starts | ends) == 0) {
      return;
    }
    if (open) {
      on_run(begin, base + std::countr_zero(ends) + 1);
      ends &= ends - 1;
      open = false;
    }
    while (ends != 0) {
      on_run(base + std::countr_zero(starts),
             base + std::countr_zero(ends) + 1);
      starts &= starts - 1;
      ends &= ends - 1;
    }
    if (starts != 0) {
      begin = base + std::countr_zero(starts);
      open = true;
    }
  };
  if (size < kBlock) {
    step(ClassifyPadded(data, size, classify), 0, 0, 0, kAll);
    return;
  }
  size_t base = 0;
  uint64_t carry = 0;
  uint32_t lo = classify(data);
  while (base + kChunk + kBlock <= size) {
    const uint32_t hi = classify(data + base + kBlock);
    const uint32_t ahead = classify(data + base + kChunk);
    step(lo | (uint64_t{hi} << kBlock), base, carry,
         uint64_t{ahead & 1} << (kChunk - 1), kAll);
    if (!progress()) {
      return;
    }
    carry = hi >> (kBlock - 1);
    lo = ahead;
    base += kChunk;
  }
  uint64_t mask = lo;
  size_t width = kBlock;
  if (size - base >= kChunk) {
    mask |= uint64_t{classify(data + base + kBlock)} << kBlock;
    width = kChunk;
  }
  const size_t end = base + width;
  if (end == size) {
    step(mask, base, carry, 0, kAll);
    SDB_ASSERT(!open);
    return;
  }
  const size_t tail_base = size - kBlock;
  const uint32_t tail = classify(data + tail_base);
  const size_t shift = end - tail_base;
  step(mask, base, carry, uint64_t{(tail >> shift) & 1} << (width - 1), kAll);
  step(tail, tail_base, mask >> (width - 1), 0, kAll << shift);
  SDB_ASSERT(!open);
}

size_t BuildUtf8CpBounds(const byte_type* data, size_t size, bool valid_utf8,
                         std::vector<uint32_t>& out);

}  // namespace irs::analysis::classify
