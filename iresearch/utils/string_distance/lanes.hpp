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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/string_distance/scratch.hpp"
#include "iresearch/utils/string_distance/units.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs::string_distance {

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

inline constexpr size_t kLanes = 64;
inline constexpr size_t kChunkUnits = 8;
inline constexpr size_t kWordChunks = kWordBits / kChunkUnits;
inline constexpr size_t kMaxPlanes = sizeof(char16_t);
inline constexpr size_t kWindowRows = 2048;

inline DistanceBatch ConstantFirst(DistanceBatch batch) noexcept {
  if (!batch.a.constant) {
    std::swap(batch.a, batch.b);
  }
  return batch;
}

using Bytes = simd::Vec<uint8_t, kLanes>;

template<typename Word>
using LaneVec = simd::Vec<Word, kLanes / sizeof(Word)>;

template<typename Word>
using LaneWords = std::array<LaneVec<Word>, sizeof(Word)>;

enum class Isa : uint8_t {
  Baseline,
  Avx512,
};

#if defined(__x86_64__)
struct IsaAxis : Axis<Isa::Baseline, Isa::Avx512> {
#else
struct IsaAxis : Axis<Isa::Baseline> {
#endif
  static Isa Of(bool avx512) noexcept {
    return avx512 ? Isa::Avx512 : Isa::Baseline;
  }
};

template<Isa kIsa, auto kFunction>
struct Compiled;

template<typename... Args, void (*kFunction)(Args...)>
struct Compiled<Isa::Baseline, kFunction> {
  IRS_NO_INLINE static void Run(Args... args) { kFunction(args...); }
};

#if defined(__x86_64__)
template<typename... Args, void (*kFunction)(Args...)>
struct Compiled<Isa::Avx512, kFunction> {
  IRS_TARGET_AVX512 IRS_NO_INLINE static void Run(Args... args) {
    kFunction(args...);
  }
};
#endif

template<typename V>
IRS_FORCE_INLINE V AndNot(const V& a, const V& b) noexcept {
  return ~a & b;
}

IRS_FORCE_INLINE inline Bytes Lookup(const simd::U8x16& table,
                                     const Bytes& index) noexcept {
  const auto halves = simd::Halves(index);
  return simd::Join(simd::Lookup16(table, halves[0]),
                    simd::Lookup16(table, halves[1]));
}

template<typename Word>
IRS_FORCE_INLINE LaneWords<Word> Widen(const Bytes* bytes) noexcept {
  if constexpr (sizeof(Word) == 1) {
    return {bytes[0]};
  } else {
    using Half = WordOf<sizeof(Word) / 2>;
    const auto low = Widen<Half>(bytes);
    const auto high = Widen<Half>(bytes + sizeof(Half));
    LaneWords<Word> words;
    for (size_t i = 0; i < sizeof(Half); ++i) {
      words[2 * i] = std::bit_cast<LaneVec<Word>>(
        simd::ZipInHalves<Half, false>(low[i], high[i]));
      words[2 * i + 1] = std::bit_cast<LaneVec<Word>>(
        simd::ZipInHalves<Half, true>(low[i], high[i]));
    }
    return words;
  }
}

template<typename Word>
IRS_FORCE_INLINE Bytes Narrow(const LaneWords<Word>& words) noexcept {
  if constexpr (sizeof(Word) == 1) {
    return words[0];
  } else {
    using Half = WordOf<sizeof(Word) / 2>;
    LaneWords<Half> halves;
    for (size_t i = 0; i < sizeof(Half); ++i) {
      halves[i] = simd::NarrowInHalves<Half>(words[2 * i], words[2 * i + 1]);
    }
    return Narrow<Half>(halves);
  }
}

template<typename LoadRow>
IRS_FORCE_INLINE std::array<Bytes, kBlock> Transpose(
  LoadRow&& load_row) noexcept {
  std::array<Bytes, kBlock> rows;
  for (size_t i = 0; i < kBlock; ++i) {
    rows[i] = simd::Join(
      simd::Join(load_row(i), load_row(i + kBlock)),
      simd::Join(load_row(i + 2 * kBlock), load_row(i + 3 * kBlock)));
  }
  for (size_t stage = 0; stage < std::bit_width(kBlock) - 1; ++stage) {
    std::array<Bytes, kBlock> next;
    for (size_t i = 0; i < kBlock / 2; ++i) {
      next[2 * i] =
        simd::ZipInHalves<uint8_t, false>(rows[i], rows[i + kBlock / 2]);
      next[2 * i + 1] =
        simd::ZipInHalves<uint8_t, true>(rows[i], rows[i + kBlock / 2]);
    }
    rows = next;
  }
  return rows;
}

IRS_FORCE_INLINE inline Bytes LowerLanes(const Bytes& units) noexcept {
  const auto halves = simd::Halves(units);
  return simd::Join(ToLower(halves[0]), ToLower(halves[1]));
}

struct LaneStrings {
  std::array<const uint8_t*, kLanes> data;
  std::array<size_t, kLanes> bytes;

  void Set(size_t lane, const void* from, size_t size) noexcept {
    data[lane] = static_cast<const uint8_t*>(from);
    bytes[lane] = size;
  }

  void Close(size_t used) noexcept {
    std::fill(data.begin() + used, data.end(), data[0]);
    std::fill(bytes.begin() + used, bytes.end(), bytes[0]);
  }
};

IRS_FORCE_INLINE inline void LoadUnitBlock(const LaneStrings& strings,
                                           size_t from, size_t planes,
                                           bool lower, Bytes* units) {
  for (size_t part = 0; part < planes; ++part) {
    const size_t offset = from * planes + part * kBlock;
    auto rows = Transpose([&](size_t lane) IRS_FORCE_INLINE {
      return LoadBlock(strings.data[lane], strings.bytes[lane], offset);
    });
    if (lower) {
      absl::c_transform(rows, rows.begin(), LowerLanes);
    }
    units = absl::c_copy(rows, units);
  }
}

using ShortTexts = std::array<simd::U8x16, kLanes>;

IRS_FORCE_INLINE inline void LoadShortTexts(const ShortTexts& texts, bool lower,
                                            Bytes* units, Bytes& seen) {
  const auto rows =
    Transpose([&](size_t lane) IRS_FORCE_INLINE { return texts[lane]; });
  for (const auto& row : rows) {
    *units++ = lower ? LowerLanes(row) : row;
    seen |= row;
  }
}

class SharedPattern {
 public:
  static constexpr size_t kMaxUnits = 32 * kWordBits;
  static constexpr size_t kChunkCost = 14;

  struct Tables {
    simd::U8x16 low;
    simd::U8x16 high;
  };

  template<typename Unit>
  static constexpr size_t kTables = sizeof(Unit) * kMaxUnits / kChunkUnits;

  SharedPattern() = default;

  template<typename Unit>
  SharedPattern(std::span<const Unit> units, Tables* tables) noexcept
    : _tables{tables},
      _planes{sizeof(Unit)},
      _chunks{(units.size() + kWordBits - 1) / kWordBits * kWordChunks} {
    std::fill_n(tables, _planes * _chunks, Tables{});
    for (size_t i = 0; i < units.size(); ++i) {
      const auto bit = static_cast<uint8_t>(1U << (i % kChunkUnits));
      for (size_t plane = 0; plane < _planes; ++plane) {
        const auto byte = static_cast<uint8_t>(units[i] >> (8 * plane));
        auto& table = tables[plane * _chunks + i / kChunkUnits];
        table.low[byte & 0x0F] |= bit;
        table.high[byte >> 4] |= bit;
      }
    }
  }

  explicit operator bool() const noexcept { return _chunks != 0; }

  template<Isa kIsa, typename Word>
  IRS_FORCE_INLINE static void Match(const SharedPattern& pattern,
                                     const Bytes* unit, size_t word,
                                     LaneWords<Word>& out) {
    std::array<Bytes, sizeof(Word)> match;
    const Tables* tables = pattern._tables + word * kWordChunks;
    for (size_t plane = 0; plane < pattern._planes; ++plane) {
      const Bytes low = unit[plane] & uint8_t{0x0F};
      const Bytes high = unit[plane] >> 4;
      for (size_t i = 0; i < match.size(); ++i) {
        const Bytes same =
          Lookup(tables[i].low, low) & Lookup(tables[i].high, high);
        match[i] = plane == 0 ? same : match[i] & same;
      }
      tables += pattern._chunks;
    }
    out = Widen<Word>(match.data());
  }

 private:
  const Tables* _tables = nullptr;
  size_t _planes = 0;
  size_t _chunks = 0;
};

class LanePatterns {
 public:
  static constexpr size_t kMaxUnits = 8 * kWordBits;
  static constexpr size_t kChunkCost = 24;

  size_t planes = 1;
  size_t longest = 0;
  Bytes* units = nullptr;

  void Prepare(size_t unit_planes, size_t longest_pattern) {
    planes = unit_planes;
    longest = longest_pattern;
    units = _inline.data();
    if (longest > kWordBits) {
      if (!_heap) {
        _heap = std::make_unique_for_overwrite<Bytes[]>(kMaxUnits * kMaxPlanes);
      }
      units = _heap.get();
    }
  }

  template<Isa kIsa, typename Word>
  IRS_FORCE_INLINE static void Match(const LanePatterns& patterns,
                                     const Bytes* unit, size_t word,
                                     LaneWords<Word>& out) {
    std::array<Bytes, sizeof(Word)> match{};
    std::array<Bytes, kChunkUnits> bits;
    if constexpr (kIsa == Isa::Avx512) {
      absl::c_transform(patterns._row_bits, bits.begin(),
                        [](uint8_t bit) { return Bytes{} + bit; });
    }
    const size_t first = word * kWordBits;
    for (size_t i = 0;
         i < match.size() && first + i * kChunkUnits < patterns.longest; ++i) {
      const Bytes* pattern =
        patterns.units + (first + i * kChunkUnits) * patterns.planes;
      const auto collect = [&]<size_t kPlanes> IRS_FORCE_INLINE {
        for (size_t bit = 0; bit < kChunkUnits; ++bit) {
          Bytes different = unit[0] ^ pattern[bit * kPlanes];
          if constexpr (kPlanes == 2) {
            different |= unit[1] ^ pattern[bit * kPlanes + 1];
          }
          const auto matched = std::bit_cast<Bytes>(different == 0);
          if constexpr (kIsa == Isa::Avx512) {
            match[i] += matched & bits[bit];
          } else {
            match[i] |= matched & static_cast<uint8_t>(1U << bit);
          }
        }
      };
      if (patterns.planes == 1) {
        collect.template operator()<1>();
      } else {
        collect.template operator()<2>();
      }
    }
    out = Widen<Word>(match.data());
  }

 private:
  std::array<uint8_t, kChunkUnits> _row_bits{1, 2, 4, 8, 16, 32, 64, 128};
  std::array<Bytes, kWordBits * kMaxPlanes> _inline;
  std::unique_ptr<Bytes[]> _heap;
};

struct LaneGroup {
  size_t count;
  size_t planes;
  size_t longest_pattern;
  size_t longest_text;
  size_t shortest_text;
  bool lower;
  std::array<uint32_t, kLanes> pattern_size;
  std::array<uint32_t, kLanes> text_size;
  std::array<uint32_t, kLanes> at;
  LaneStrings texts;
  std::array<Bytes, kBlock * kMaxPlanes> units;

  void Close(size_t used, size_t unit_planes) noexcept {
    count = used;
    planes = unit_planes;
    for (size_t lane = used; lane < kLanes; ++lane) {
      pattern_size[lane] = pattern_size[0];
      text_size[lane] = text_size[0];
    }
    uint32_t pattern = 1;
    uint32_t longest = 0;
    uint32_t shortest = std::numeric_limits<uint32_t>::max();
    for (size_t lane = 0; lane < kLanes; ++lane) {
      pattern = std::max(pattern, pattern_size[lane]);
      longest = std::max(longest, text_size[lane]);
      shortest = std::min(shortest, text_size[lane]);
    }
    longest_pattern = pattern;
    longest_text = longest;
    shortest_text = shortest;
  }
};

IRS_FORCE_INLINE inline Bytes Remaining(
  const std::array<uint32_t, kLanes>& sizes, size_t from,
  uint32_t most) noexcept {
  std::array<uint8_t, kLanes> left;
  const auto begin = static_cast<uint32_t>(from);
  for (size_t lane = 0; lane < kLanes; ++lane) {
    const uint32_t size = std::max(sizes[lane], begin) - begin;
    left[lane] = static_cast<uint8_t>(std::min(size, most));
  }
  return simd::Load<Bytes>(left.data());
}

inline constexpr simd::U8x16 kLowBits = {0x00, 0x01, 0x03, 0x07, 0x0F, 0x1F,
                                         0x3F, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF,
                                         0xFF, 0xFF, 0xFF, 0xFF};

template<typename Word>
IRS_FORCE_INLINE LaneWords<Word> LowRows(const Bytes& sizes) noexcept {
  std::array<Bytes, sizeof(Word)> rows;
  for (size_t i = 0; i < sizeof(Word); ++i) {
    const Bytes rest = __builtin_elementwise_sub_sat(
      sizes, Bytes{} + static_cast<uint8_t>(i * kChunkUnits));
    rows[i] = Lookup(kLowBits, __builtin_elementwise_min(
                                 rest, Bytes{} + uint8_t{kChunkUnits}));
  }
  return Widen<Word>(rows.data());
}

template<Isa kIsa, typename Step>
IRS_FORCE_INLINE void ForEachUnit(LaneGroup& group, size_t words,
                                  InterruptBudget& budget, Step&& step) {
  for (size_t at = 0; at < group.longest_text; at += kBlock) {
    if (at != 0) {
      Compiled<kIsa, LoadUnitBlock>::Run(group.texts, at, group.planes,
                                         group.lower, group.units.data());
    }
    budget.Spend(words * kBlock * kLanes);
    const size_t end = std::min(kBlock, group.longest_text - at);
    const size_t all = std::min(end, std::max(group.shortest_text, at) - at);
    const Bytes* unit = group.units.data();
    size_t i = 0;
    for (; i < all; ++i, unit += group.planes) {
      step.template operator()<true>(unit, Bytes{});
    }
    if (i == end) {
      continue;
    }
    const Bytes rest = Remaining(group.text_size, at, kBlock);
    for (; i < end; ++i, unit += group.planes) {
      step.template operator()<false>(
        unit, std::bit_cast<Bytes>(rest > static_cast<uint8_t>(i)));
    }
  }
}

inline constexpr size_t kManyWords = 0;

struct LaneShapeAxis
  : Axis<size_t{1}, size_t{2}, size_t{4}, size_t{8}, kManyWords> {
  static constexpr size_t Of(size_t pattern) noexcept {
    return pattern > kWordBits
             ? kManyWords
             : std::bit_ceil((pattern + kChunkUnits - 1) / kChunkUnits);
  }
};

struct UnitLanesAxis : Axis<size_t{8}, size_t{16}, size_t{32}, size_t{64}> {
  static constexpr size_t Of(size_t size) noexcept {
    return std::bit_ceil(std::max(size, size_t{8}));
  }
};

struct LaneRow {
  uint32_t at : 31;
  uint32_t swapped : 1;
  uint32_t start;
  uint32_t pattern_size;
  uint32_t text_size;
};

inline constexpr size_t kExactTextBits = 6;
inline constexpr size_t kTextOctaveBits = 3;
inline constexpr size_t kTextBuckets =
  (size_t{1} << kExactTextBits) + ((32 - kExactTextBits) << kTextOctaveBits);

constexpr size_t TextBucket(size_t size) noexcept {
  const auto width = static_cast<size_t>(std::bit_width(size));
  if (width <= kExactTextBits) {
    return size;
  }
  const size_t octave = width - kExactTextBits - 1;
  return (size_t{1} << kExactTextBits) + (octave << kTextOctaveBits) +
         ((size >> (width - kTextOctaveBits - 1)) &
          ((size_t{1} << kTextOctaveBits) - 1));
}

constexpr size_t PatternBucket(size_t size) noexcept {
  const size_t chunks = (size + kChunkUnits - 1) / kChunkUnits;
  return chunks <= kWordChunks ? static_cast<size_t>(std::bit_width(chunks - 1))
                               : 2 + (chunks + kWordChunks - 1) / kWordChunks;
}

class RowOrder {
 public:
  std::span<const uint16_t> Sort(std::span<const LaneRow> rows) noexcept {
    SDB_ASSERT(rows.size() <= kWindowRows);
    size_t least = std::numeric_limits<size_t>::max();
    size_t most = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
      const size_t key = PatternBucket(rows[i].pattern_size) * kTextBuckets +
                         TextBucket(rows[i].text_size);
      _keys[i] = static_cast<uint16_t>(key);
      least = std::min(least, key);
      most = std::max(most, key);
    }
    const size_t buckets = most - least + 2;
    SDB_ASSERT(buckets <= _starts.size());
    std::fill_n(_starts.begin(), buckets, 0);
    for (size_t i = 0; i < rows.size(); ++i) {
      ++_starts[_keys[i] - least + 1];
    }
    for (size_t i = 1; i < buckets; ++i) {
      _starts[i] += _starts[i - 1];
    }
    for (size_t i = 0; i < rows.size(); ++i) {
      _order[_starts[_keys[i] - least]++] = static_cast<uint16_t>(i);
    }
    return {_order.data(), rows.size()};
  }

 private:
  static constexpr size_t kPatternBuckets =
    PatternBucket(LanePatterns::kMaxUnits) + 1;

  std::array<uint16_t, kWindowRows> _keys;
  std::array<uint16_t, kPatternBuckets * kTextBuckets + 1> _starts;
  std::array<uint16_t, kWindowRows> _order;
};

enum class Output : uint8_t {
  Exact,
  Limited,
  Answers,
};

constexpr int32_t TriesFor(size_t rows) noexcept {
  constexpr size_t kRowsPerTry = 128;
  return static_cast<int32_t>(2 + rows / kRowsPerTry);
}

template<typename Kernel>
class LaneRun {
 public:
  LaneRun(Kernel& kernel, const DistanceBatch& batch)
    : _kernel{kernel},
      _batch{ConstantFirst(batch)},
      _lower{_batch.unit == TextUnit::ByteToLower},
      _middles{TriesFor(_batch.count)} {
    if (Kernel::kSharesPattern && _batch.a.constant) {
      PrepareConstant(_batch.a[0].AsView());
    }
  }

  void Run() {
    Resolve(_batch.Layout(bool{_shared}), [&]<RowLayout kLayout> {
      for (size_t from = 0; from < _batch.count; from += kWindowRows) {
        const size_t to = std::min(_batch.count, from + kWindowRows);
        _narrow = 0;
        if (_shared) {
          CollectConstant<kLayout>(from, to);
        } else {
          CollectColumns<kLayout>(from, to);
        }
        RunRows({_rows.data(), _narrow}, 1, false);
        RunWideRows();
      }
    });
  }

 private:
  static constexpr size_t kArenaUnits = size_t{1} << 16;
  static constexpr size_t kMostUnfolded = 2 * kWordBits;
  static constexpr size_t kAloneStepCost = 8;
  static constexpr size_t kAloneRowCost = 128;
  static constexpr int32_t kMiddlePays = 4;
  static constexpr size_t kLeastUncounted = 256;

  using Tables = SharedPattern::Tables;

  void PrepareConstant(std::string_view pattern) {
    constexpr size_t kMost =
      std::min(Kernel::kMaxUnits, SharedPattern::kMaxUnits);
    const size_t size = CountUnits(_batch.unit, pattern);
    if (size == 0 || size > kMost) {
      return;
    }
    _constant = pattern;
    _pattern =
      _batch.unit == TextUnit::Byte
        ? AsBytes(pattern)
        : LoadUnits(_batch.unit, pattern, _folded.data(), UnitCodes<uint8_t>{});
    _shared = {_pattern, _tables.data()};
  }

  void ShareCharacters() {
    _codes.Clear();
    const size_t size = Decode(_constant, Side::Pattern, _characters.data());
    _valid = utf8_utils::IsValid(_constant.data(), _constant.size());
    _head_units = _characters.data();
    if (_codes.count != 0) {
      _head_units = _cut_characters.data();
      DecodeCharacters<char16_t>(_constant, _cut_characters.data(), {});
    }
    const std::span<const char16_t> units{_characters.data(), size};
    _shared_wide = {units, _wide_tables.data()};
    UnitRange range;
    range.Add(units, kNonAscii, 0xFFFF);
    if (size > kBlock && range.high - range.low < kNonAscii - 1) {
      _low = range.low;
      FoldToBytes(units, range.low, _folded.data());
      _shared = {_pattern, _tables.data()};
    }
  }

  bool NeedsDecoding(std::string_view text) const noexcept {
    return text.size() > Kernel::kMaxUnits || !IsNarrow(_batch.unit, text);
  }

  bool AreEqual(std::string_view a, std::string_view b) const noexcept {
    return a.size() == b.size() && !a.empty() && !Splits(_batch.unit, a, 0) &&
           HaveSameBytes(a.data(), b.data(), a.size());
  }

  bool SettlesEqual(const simd::U8x16& a, size_t a_size, const simd::U8x16& b,
                    size_t b_size, uint32_t at) noexcept {
    if constexpr (Kernel::kFindsEqual) {
      const size_t different = (a_size ^ b_size) | simd::MoveMask(a != b);
      if (different == 0 && (_batch.unit != TextUnit::Character ||
                             !utf8_utils::IsContinuation(a[0]))) {
        _kernel.BothEqual(at);
        return true;
      }
    }
    return false;
  }

  template<RowLayout kLayout>
  void CollectConstant(size_t from, size_t to) {
    constexpr bool kFlat = kLayout == RowLayout::Flat;
    const StringArgument texts = _batch.b;
    const size_t constant_size = _constant.size();
    const auto constant =
      LoadBlock(AsBytes(_constant).data(), constant_size, 0);
    _short.pattern_size.fill(static_cast<uint32_t>(_pattern.size()));
    size_t lane = 0;
    for (size_t i = from; i < to; ++i) {
      if constexpr (kLayout == RowLayout::Scattered) {
        _batch.PrefetchAhead(i);
      }
      const uint32_t at = kFlat ? static_cast<uint32_t>(i) : _batch.RowAt(i);
      const auto& text = texts.At<kFlat>(kFlat ? i : at);
      const uint32_t text_size = text.GetSize();
      if (!IsShort(text_size)) {
        AddText({DataOf(text), text_size}, at);
        continue;
      }
      const auto units = LoadShort(DataOf(text), text_size);
      if (SettlesEqual(units, text_size, constant, constant_size, at)) {
        continue;
      }
      _short_texts[lane] = units;
      _short.text_size[lane] = text_size;
      _short.at[lane] = at;
      if (++lane == kLanes) {
        RunShort(lane);
        lane = 0;
      }
    }
    if (lane != 0) {
      RunShort(lane);
    }
  }

  template<RowLayout kLayout>
  void CollectColumns(size_t from, size_t to) {
    constexpr bool kFlat = kLayout == RowLayout::Flat;
    const StringArgument patterns = _batch.a;
    const StringArgument texts = _batch.b;
    size_t lane = 0;
    for (size_t i = from; i < to; ++i) {
      if constexpr (kLayout == RowLayout::Scattered) {
        _batch.PrefetchAhead(i);
      }
      const uint32_t at = kFlat ? static_cast<uint32_t>(i) : _batch.RowAt(i);
      const auto& a = patterns.At<kFlat>(kFlat ? i : at);
      const auto& b = texts.At<kFlat>(kFlat ? i : at);
      const char* const pattern = DataOf(a);
      const char* const text = DataOf(b);
      const uint32_t pattern_size = a.GetSize();
      const uint32_t text_size = b.GetSize();
      if (!IsShort(pattern_size) || !IsShort(text_size)) {
        AddPair({pattern, pattern_size}, {text, text_size}, at);
        continue;
      }
      const auto pattern_units = LoadShort(pattern, pattern_size);
      const auto text_units = LoadShort(text, text_size);
      if (SettlesEqual(pattern_units, pattern_size, text_units, text_size,
                       at)) {
        continue;
      }
      _short_patterns[lane] = pattern_units;
      _short_texts[lane] = text_units;
      _short.pattern_size[lane] = pattern_size;
      _short.text_size[lane] = text_size;
      _short.at[lane] = at;
      if (++lane == kLanes) {
        RunShort(lane);
        lane = 0;
      }
    }
    if (lane != 0) {
      RunShort(lane);
    }
  }

  IRS_FORCE_INLINE void AddText(std::string_view text, uint32_t at) {
    if (text.empty()) {
      _kernel.OneEmpty(at, _pattern.size());
      return;
    }
    if (AreEqual(text, _constant)) {
      _kernel.BothEqual(at);
      return;
    }
    if (NeedsDecoding(text)) {
      AddWide(_constant, text, at);
      return;
    }
    const size_t gap = std::max(_pattern.size(), text.size()) -
                       std::min(_pattern.size(), text.size());
    if (IsTooWide(gap, at) || Settles(_pattern, AsBytes(text), at)) {
      return;
    }
    _rows[_narrow++] = {.at = at,
                        .pattern_size = static_cast<uint32_t>(_pattern.size()),
                        .text_size = static_cast<uint32_t>(text.size())};
  }

  IRS_FORCE_INLINE void AddPair(std::string_view a, std::string_view b,
                                uint32_t at) {
    const bool swapped = a.size() > b.size();
    if (swapped) {
      std::swap(a, b);
    }
    if (IsTooWide(b.size() - a.size(), at) && !NeedsDecoding(a) &&
        !NeedsDecoding(b)) {
      return;
    }
    const char* const begin = a.data();
    if constexpr (Kernel::kStripsAffixes) {
      if (!a.empty()) {
        StripAffixes(_batch.unit, a, b);
      }
    } else if (AreEqual(a, b)) {
      _kernel.BothEqual(at);
      return;
    }
    if (a.empty()) {
      _kernel.OneEmpty(at, CountUnits(_batch.unit, b));
      return;
    }
    if (NeedsDecoding(a) || NeedsDecoding(b)) {
      AddWide(a, b, at);
      return;
    }
    const bool fits = a.size() <= LanePatterns::kMaxUnits;
    if ((fits || Kernel::kHasLimits) && Settles(AsBytes(a), AsBytes(b), at)) {
      return;
    }
    if (!fits) {
      _kernel.Pair(a, b, at);
      return;
    }
    _rows[_narrow++] = {.at = at,
                        .swapped = swapped,
                        .start = static_cast<uint32_t>(a.data() - begin),
                        .pattern_size = static_cast<uint32_t>(a.size()),
                        .text_size = static_cast<uint32_t>(b.size())};
  }

  IRS_FORCE_INLINE bool IsTooWide(size_t gap, uint32_t at) noexcept {
    if constexpr (Kernel::kHasLimits) {
      return _kernel.IsTooWide(gap, at);
    } else {
      return false;
    }
  }

  template<typename Unit>
  IRS_FORCE_INLINE bool Settles(std::span<const Unit> pattern,
                                std::span<const Unit> text, uint32_t at) {
    if constexpr (Kernel::kHasLimits) {
      return _lower ? _kernel.AreCloseAnyway(pattern.size(), text.size(), at)
                    : _kernel.Settles(pattern, text, bool{_shared}, at);
    } else if constexpr (requires { Kernel::kLeastLong; }) {
      const size_t shorter = std::min(pattern.size(), text.size());
      if (shorter < Kernel::kLeastLong) [[likely]] {
        return false;
      }
      const bool shared{_shared};
      return !_lower &&
             (pattern.size() <= text.size()
                ? _kernel.SettlesBeforeLanes(pattern, text, shared, at)
                : _kernel.SettlesBeforeLanes(text, pattern, shared, at));
    } else {
      return false;
    }
  }

  size_t Decode(std::string_view text, Side side, char16_t* out) noexcept {
    return DecodeCharacters<char16_t>(text, out,
                                      {.codes = &_codes, .side = side});
  }

  bool HeadExceedsLimit(std::string_view a, size_t a_units, std::string_view b,
                        size_t b_units, size_t head, uint32_t at) {
    const auto [shorter, longer] = std::minmax(a_units, b_units);
    const size_t gap = longer - shorter;
    const auto window = [&](std::string_view text,
                            size_t units) IRS_FORCE_INLINE {
      const size_t most = head + units - shorter;
      const size_t usual = most * (text.size() > 3 * units   ? 4
                                   : text.size() > 2 * units ? 3
                                                             : 2);
      return TakeWindow(
        _batch.unit, text,
        head <= kWordBits
          ? usual
          : std::min(usual, text.size() * most / units + kBlock));
    };
    const auto a_window = _shared ? std::string_view{} : window(a, a_units);
    const auto b_window = window(b, b_units);
    const size_t a_room = a_window.size() + kDecodeMargin;
    const size_t room = a_room + b_window.size() + kDecodeMargin;
    if (room > kArenaUnits - _arena_used) {
      if (room > kArenaUnits) {
        return false;
      }
      RunWideRows();
    }
    char16_t* const memory = _arena.data() + _arena_used;
    const auto decode = [&](std::string_view text, size_t units,
                            char16_t* out) {
      const size_t size = DecodeCharacters<char16_t>(text, out, {});
      return std::span<const char16_t>{out,
                                       std::min(size, head + units - shorter)};
    };
    auto a_head =
      _shared ? std::span<const char16_t>{_head_units, head + a_units - shorter}
              : decode(a_window, a_units, memory);
    auto b_head = decode(b_window, b_units, memory + a_room);
    if (a_units > b_units) {
      std::swap(a_head, b_head);
    }
    const size_t reached = std::min(a_head.size() + gap, b_head.size());
    return reached > gap &&
           _kernel.ExceedsLimit(a_head.first(reached - gap),
                                b_head.first(reached), at,
                                [&] { return LikelyNeedsCodes(a, b); });
  }

  IRS_NO_INLINE bool StartsExceedLimit(std::string_view a, std::string_view b,
                                       size_t head, uint32_t at) {
    using Units = std::array<char16_t, kLeastUncounted + kDecodeMargin>;
    Units a_units;
    Units b_units;
    const auto decode = [&](std::string_view text, Units& units) {
      const auto window = TakeWindow(_batch.unit, text, 3 * head);
      const size_t size =
        window.size() <= kLeastUncounted
          ? DecodeCharacters<char16_t>(window, units.data(), {})
          : 0;
      return std::span<const char16_t>{units.data(), size};
    };
    const auto a_head =
      _shared ? std::span<const char16_t>{_head_units, _pattern.size()}
              : decode(a, a_units);
    const auto b_head = decode(b, b_units);
    return a_head.size() >= head && b_head.size() >= head &&
           _kernel.ExceedsLimit(a_head.first(head), b_head.first(head), at,
                                [] { return false; });
  }

  bool LikelyNeedsCodes(std::string_view a, std::string_view b) const noexcept {
    const auto starts_with_one = [](std::string_view text) {
      return HasSupplementary(text.substr(0, 2 * kWordBits));
    };
    return starts_with_one(b) || (!_shared && starts_with_one(a));
  }

  bool AreValid(std::string_view a, std::string_view b) const noexcept {
    return (_shared ? _valid : utf8_utils::IsValid(a.data(), a.size())) &&
           utf8_utils::IsValid(b.data(), b.size());
  }

  bool SettlesMiddle(std::string_view a, std::string_view b, uint32_t at) {
    if constexpr (Kernel::kStripsAffixes) {
      using Block = simd::U8x32;
      if (_pattern.size() <= kWordBits || _middles <= 0) [[likely]] {
        return false;
      }
      if (b.size() < sizeof(Block)) {
        return false;
      }
      const auto differences = [](const char* x,
                                  const char* y) IRS_FORCE_INLINE {
        return simd::Load<Block>(x) ^ simd::Load<Block>(y);
      };
      if (simd::AnyLane(differences(a.data(), b.data()) |
                        differences(a.data() + a.size() - sizeof(Block),
                                    b.data() + b.size() - sizeof(Block)))) {
        return false;
      }
      const size_t whole = a.size() + b.size();
      StripAffixes(_batch.unit, a, b);
      if (4 * (a.size() + b.size()) <= whole) {
        _middles += kMiddlePays;
        _kernel.Pair(a, b, at);
        return true;
      }
      --_middles;
    }
    return false;
  }

  size_t RoomFor(std::string_view a, std::string_view b) const noexcept {
    return (_shared ? 0 : a.size()) + b.size() + kDecodeMargin;
  }

  bool SettlesLong(std::string_view a, std::string_view b, uint32_t at) {
    size_t head = 0;
    if constexpr (Kernel::kHasLimits) {
      if (std::min(a.size(), b.size()) >= kLeastUncounted) {
        head = _kernel.UncountedHead(at);
        if (head != 0 && StartsExceedLimit(a, b, head, at)) {
          return true;
        }
      }
    }
    const size_t a_units =
      _shared ? _pattern.size() : CountUnits(_batch.unit, a);
    const size_t b_units = CountUnits(_batch.unit, b);
    const auto [shorter, longer] = std::minmax(a_units, b_units);
    if constexpr (Kernel::kHasLimits) {
      if (_kernel.IsTooWide(longer - shorter, at) ||
          _kernel.AreCloseAnyway(a_units, b_units, at) ||
          SettlesMiddle(a, b, at)) {
        return true;
      }
      while ((head = _kernel.NextHead(shorter, head, at)) != 0) {
        if (HeadExceedsLimit(a, a_units, b, b_units, head, at)) {
          return true;
        }
      }
      if (_kernel.AllowsFewEdits(a, b, a_units, b_units, bool{_shared}, at) &&
          AreValid(a, b)) {
        _kernel.FewEdits(a, b, a_units, b_units, at);
        return true;
      }
      if (!_shared && _kernel.SparesCodes(shorter, at) &&
          LikelyNeedsCodes(a, b)) {
        _kernel.Pair(a, b, at);
        return true;
      }
    } else if (SettlesMiddle(a, b, at)) {
      return true;
    }
    if (longer <= Kernel::kMaxUnits && RoomFor(a, b) <= kArenaUnits &&
        (_shared || shorter <= LanePatterns::kMaxUnits)) {
      return false;
    }
    _kernel.Pair(a, b, at);
    return true;
  }

  void AddWide(std::string_view a, std::string_view b, uint32_t at) {
    constexpr size_t kShortBytes =
      std::min(Kernel::kMaxUnits, LanePatterns::kMaxUnits);
    if (_batch.unit != TextUnit::Character) {
      _kernel.Pair(a, b, at);
      return;
    }
    if (!_shared) {
      _codes.Clear();
    } else if (!_shared_wide) {
      ShareCharacters();
    }
    const bool counts_units =
      Kernel::kHasLimits || std::max(a.size(), b.size()) > kShortBytes;
    if (counts_units ? SettlesLong(a, b, at) : SettlesMiddle(a, b, at)) {
      return;
    }
    if (RoomFor(a, b) > kArenaUnits - _arena_used) {
      RunWideRows();
    }
    char16_t* const units = _arena.data() + _arena_used;
    const size_t first =
      _shared ? _pattern.size() : Decode(a, Side::Pattern, units);
    if (!_codes.complete) {
      _kernel.Pair(a, b, at);
      return;
    }
    char16_t* const text = _shared ? units : units + first;
    const size_t second = Decode(b, Side::Text, text);
    if (first == 0 || second == 0) {
      _kernel.OneEmpty(at, first + second);
      return;
    }
    if (Settles(std::span<const char16_t>{_shared ? _characters.data() : units,
                                          first},
                std::span<const char16_t>{text, second}, at)) {
      return;
    }
    if (_low) {
      FoldToBytes({text, second}, *_low, reinterpret_cast<uint8_t*>(text));
    }
    const bool swapped = !_shared && first > second;
    const auto [shorter, longer] = std::minmax(first, second);
    _rows[kWindowRows - ++_wide] = {
      .at = at,
      .swapped = swapped,
      .start = static_cast<uint32_t>(_arena_used),
      .pattern_size = static_cast<uint32_t>(_shared ? first : shorter),
      .text_size = static_cast<uint32_t>(_shared ? second : longer)};
    _arena_used += static_cast<size_t>(text - units) + second;
    if (_wide % kLanes == 0 &&
        kArenaUnits - _arena_used < _arena_used / _wide * kLanes) {
      RunWideRows();
    }
  }

  void AddShortWide(uint32_t at) {
    std::string_view a = _batch.a[at].AsView();
    std::string_view b = _batch.b[at].AsView();
    if constexpr (Kernel::kStripsAffixes) {
      if (!_shared) {
        StripAffixes(_batch.unit, a, b);
      }
    }
    AddWide(a, b, at);
  }

  void RunShort(size_t count) {
    std::fill(_short_texts.begin() + count, _short_texts.end(),
              _short_texts[0]);
    _short.Close(count, 1);
    if (!_shared) {
      std::fill(_short_patterns.begin() + count, _short_patterns.end(),
                _short_patterns[0]);
      _own.Prepare(1, _short.longest_pattern);
    }
    Bytes seen{};
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      using Load = Compiled<kIsa, LoadShortTexts>;
      Load::Run(_short_texts, _lower, _short.units.data(), seen);
      if (!_shared) {
        Load::Run(_short_patterns, _lower, _own.units, seen);
      }
    });
    uint64_t wide =
      _batch.unit == TextUnit::Character
        ? simd::MoveMask(seen >= kNonAscii) & (~uint64_t{0} >> (kLanes - count))
        : 0;
    if (2 * static_cast<size_t>(std::popcount(wide)) > count) {
      RunDecoded(count);
      return;
    }
    RunGroup(_short);
    for (; wide != 0; wide &= wide - 1) {
      AddShortWide(_short.at[static_cast<size_t>(std::countr_zero(wide))]);
    }
  }

  void RunDecoded(size_t count) {
    constexpr size_t kSlotUnits = kBlock + kDecodeWindow;
    std::array<char16_t, 2 * kLanes * kSlotUnits> units;
    LaneStrings patterns;
    if (_shared && !_shared_wide) {
      ShareCharacters();
    }
    if (_shared && !_codes.complete) {
      for (size_t lane = 0; lane < count; ++lane) {
        RunAlone(_short.at[lane]);
      }
      return;
    }
    char16_t* slot = units.data();
    const auto decode = [&](size_t lane, const ShortTexts& texts, Side side,
                            std::array<uint32_t, kLanes>& sizes,
                            LaneStrings& strings) {
      const size_t size = DecodeShort(texts[lane], sizes[lane], slot,
                                      {.codes = &_codes, .side = side});
      sizes[lane] = static_cast<uint32_t>(size);
      strings.Set(lane, slot, kSlotUnits * sizeof(char16_t));
      slot += kSlotUnits;
    };
    for (size_t lane = 0; lane < count; ++lane) {
      if (!_shared) {
        _codes.Clear();
        decode(lane, _short_patterns, Side::Pattern, _short.pattern_size,
               patterns);
      }
      decode(lane, _short_texts, Side::Text, _short.text_size, _short.texts);
    }
    LoadGroup(_short, patterns, count, sizeof(char16_t));
    RunGroup(_short);
  }

  void LoadGroup(LaneGroup& group, LaneStrings& patterns, size_t count,
                 size_t planes) {
    group.Close(count, planes);
    group.texts.Close(count);
    if (!_shared) {
      patterns.Close(count);
      _own.Prepare(planes, group.longest_pattern);
    }
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      using Load = Compiled<kIsa, LoadUnitBlock>;
      Load::Run(group.texts, 0, planes, _lower, group.units.data());
      for (size_t at = 0; !_shared && at < group.longest_pattern;
           at += kBlock) {
        Load::Run(patterns, at, planes, _lower, _own.units + at * planes);
      }
    });
  }

  void RunAlone(uint32_t at) {
    _kernel.Pair(_batch.a[at].AsView(), _batch.b[at].AsView(), at);
  }

  void SetLane(LaneGroup& group, LaneStrings& patterns, size_t lane,
               size_t planes, bool in_arena,
               const LaneRow& row) const noexcept {
    if (!in_arena) {
      const auto units = [&](const StringArgument& side) {
        return side[row.at].GetData() + row.start;
      };
      group.texts.Set(lane, units(row.swapped ? _batch.a : _batch.b),
                      row.text_size);
      if (!_shared) {
        patterns.Set(lane, units(row.swapped ? _batch.b : _batch.a),
                     row.pattern_size);
      }
      return;
    }
    const auto readable = [&](size_t units) {
      return (units * planes + kBlock - 1) / kBlock * kBlock;
    };
    const auto* const first =
      reinterpret_cast<const uint8_t*>(_arena.data() + row.start);
    if (_shared) {
      group.texts.Set(lane, first, readable(row.text_size));
      return;
    }
    const auto* const second =
      first + planes * (row.swapped ? row.text_size : row.pattern_size);
    group.texts.Set(lane, row.swapped ? first : second,
                    readable(row.text_size));
    patterns.Set(lane, row.swapped ? second : first,
                 readable(row.pattern_size));
  }

  size_t FoldRows(std::span<LaneRow> rows) noexcept {
    const auto units = [&](const LaneRow& row) {
      return std::span<const char16_t>{
        _arena.data() + row.start, size_t{row.pattern_size} + row.text_size};
    };
    const auto range = [](std::span<const char16_t> units) {
      UnitRange range;
      range.Add(units, kNonAscii, 0xFFFF);
      return range;
    };
    const auto rest =
      std::partition(rows.begin(), rows.end(), [&](const LaneRow& row) {
        return row.pattern_size > kMostUnfolded &&
               range(units(row).first(kWordBits)).FitsBytes() &&
               range(units(row)).FitsBytes();
      });
    const auto groups = [](size_t count) {
      return (count + kLanes - 1) / kLanes;
    };
    const auto folded = static_cast<size_t>(rest - rows.begin());
    if (groups(folded) + 2 * groups(rows.size() - folded) >=
        2 * groups(rows.size())) {
      return 0;
    }
    for (const LaneRow& row : rows.first(folded)) {
      const auto pair = units(row);
      FoldToBytes(pair, range(pair).low,
                  reinterpret_cast<uint8_t*>(_arena.data() + row.start));
    }
    return folded;
  }

  void RunWideRows() {
    const std::span<LaneRow> rows{_rows.data() + kWindowRows - _wide, _wide};
    const size_t folded = !_shared ? FoldRows(rows) : _low ? _wide : 0;
    RunRows(rows.first(folded), 1, true);
    RunRows(rows.subspan(folded), sizeof(char16_t), true);
    _wide = 0;
    _arena_used = 0;
  }

  void RunRows(std::span<const LaneRow> rows, size_t planes, bool in_arena) {
    if (rows.empty()) {
      return;
    }
    const auto order = _order.Sort(rows);
    LaneGroup group;
    LaneStrings patterns;
    for (size_t from = 0; from < order.size(); from += kLanes) {
      const size_t count = std::min(kLanes, order.size() - from);
      size_t alone_cost = 0;
      size_t longest_pattern = 0;
      size_t longest_text = 0;
      for (size_t lane = 0; lane < count; ++lane) {
        const LaneRow& row = rows[order[from + lane]];
        group.pattern_size[lane] = row.pattern_size;
        group.text_size[lane] = row.text_size;
        group.at[lane] = row.at;
        SetLane(group, patterns, lane, planes, in_arena, row);
        longest_pattern = std::max<size_t>(longest_pattern, row.pattern_size);
        longest_text = std::max<size_t>(longest_text, row.text_size);
        alone_cost +=
          row.text_size * ((row.pattern_size + kWordBits - 1) / kWordBits);
      }
      const size_t shape = LaneShapeAxis::Of(longest_pattern);
      const size_t chunks =
        shape != kManyWords
          ? shape
          : (longest_pattern + kWordBits - 1) / kWordBits * kWordChunks;
      if (alone_cost * kAloneStepCost + count * kAloneRowCost <
          longest_text * chunks *
            (_shared ? SharedPattern::kChunkCost : LanePatterns::kChunkCost)) {
        for (size_t lane = 0; lane < count; ++lane) {
          RunAlone(group.at[lane]);
        }
        continue;
      }
      LoadGroup(group, patterns, count, planes);
      RunGroup(group);
    }
  }

  void RunGroup(LaneGroup& group) {
    group.lower = _lower;
    if constexpr (Kernel::kSharesPattern) {
      if (_shared) {
        _kernel.Group(group.planes == 1 ? _shared : _shared_wide, group);
        return;
      }
    }
    _kernel.Group(_own, group);
  }

  Kernel& _kernel;
  const DistanceBatch _batch;
  const bool _lower;
  int32_t _middles;
  bool _valid = false;
  std::optional<uint32_t> _low;
  SharedPattern _shared;
  SharedPattern _shared_wide;
  std::string_view _constant;
  std::span<const uint8_t> _pattern;
  size_t _narrow = 0;
  size_t _wide = 0;
  size_t _arena_used = 0;
  LanePatterns _own;
  RowOrder _order;
  LaneGroup _short;
  ShortTexts _short_patterns;
  ShortTexts _short_texts;
  SupplementaryCodes _codes;
  std::array<LaneRow, kWindowRows> _rows;
  std::array<uint8_t, SharedPattern::kMaxUnits + kDecodeMargin> _folded;
  std::array<char16_t, SharedPattern::kMaxUnits + kDecodeMargin> _characters;
  std::array<char16_t, SharedPattern::kMaxUnits + kDecodeMargin>
    _cut_characters;
  const char16_t* _head_units = nullptr;
  std::array<Tables, SharedPattern::kTables<uint8_t>> _tables;
  std::array<Tables, SharedPattern::kTables<char16_t>> _wide_tables;
  std::array<char16_t, kArenaUnits> _arena;
};

template<typename Kernel>
IRS_NO_INLINE void RunLanes(Kernel& kernel, const DistanceBatch& batch) {
  LaneRun{kernel, batch}.Run();
}

#pragma clang diagnostic pop

}  // namespace irs::string_distance
