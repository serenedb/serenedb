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

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/string_distance/units.hpp"

namespace irs::string_distance {

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

inline constexpr size_t kLanes = 64;
inline constexpr size_t kChunkUnits = 8;
inline constexpr size_t kWordChunks = kWordBits / kChunkUnits;
inline constexpr size_t kMaxPlanes = sizeof(char16_t);

inline DistanceBatch ConstantFirst(DistanceBatch batch) noexcept {
  if (!batch.a.constant) {
    std::swap(batch.a, batch.b);
  }
  return batch;
}

class InterruptBudget {
 public:
  explicit InterruptBudget(duckdb::ClientContext* context) noexcept
    : _context{context} {}

  IRS_FORCE_INLINE void Spend(size_t words) {
    _spent += words;
    if (_spent >= kWordsPerCheck) [[unlikely]] {
      _spent = 0;
      if (_context) {
        _context->InterruptCheck();
      }
    }
  }

 private:
  static constexpr size_t kWordsPerCheck = size_t{1} << 21;

  duckdb::ClientContext* _context;
  size_t _spent = 0;
};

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

struct LaneStrings {
  std::array<const uint8_t*, kLanes> data;
  std::array<size_t, kLanes> bytes;
};

IRS_FORCE_INLINE inline Bytes LowerLanes(const Bytes& units) noexcept {
  const auto halves = simd::Halves(units);
  return simd::Join(ToLower(halves[0]), ToLower(halves[1]));
}

IRS_FORCE_INLINE inline void LoadUnits(const LaneStrings& strings, size_t from,
                                       size_t planes, bool lower,
                                       Bytes* units) {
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

  template<typename Unit>
  explicit SharedPattern(std::span<const Unit> units)
    : _planes{sizeof(Unit)},
      _chunks{(units.size() + kWordBits - 1) / kWordBits * kWordChunks} {
    _tables.resize(_planes * _chunks);
    for (size_t i = 0; i < units.size(); ++i) {
      const auto bit = static_cast<uint8_t>(1U << (i % kChunkUnits));
      for (size_t plane = 0; plane < _planes; ++plane) {
        const auto byte = static_cast<uint8_t>(units[i] >> (8 * plane));
        auto& tables = _tables[plane * _chunks + i / kChunkUnits];
        tables.low[byte & 0x0F] |= bit;
        tables.high[byte >> 4] |= bit;
      }
    }
  }

  template<typename Word>
  IRS_FORCE_INLINE static void Match(const SharedPattern& pattern,
                                     const Bytes* unit, size_t word,
                                     LaneWords<Word>& out) {
    std::array<Bytes, sizeof(Word)> match;
    const Tables* tables = pattern._tables.data() + word * kWordChunks;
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
  struct Tables {
    simd::U8x16 low{};
    simd::U8x16 high{};
  };

  std::vector<Tables> _tables;
  size_t _planes;
  size_t _chunks;
};

class LanePatterns {
 public:
  static constexpr size_t kMaxUnits = 8 * kWordBits;
  static constexpr size_t kChunkCost = 24;

  size_t planes = 1;
  size_t longest = 0;
  ScratchVector<Bytes> units;

  void Prepare(size_t unit_planes, size_t longest_pattern) {
    planes = unit_planes;
    longest = longest_pattern;
    const size_t blocks = (longest + kBlock - 1) / kBlock * planes;
    units.resize(std::max(units.size(), blocks * kBlock));
  }

  template<typename Word>
  IRS_FORCE_INLINE static void Match(const LanePatterns& patterns,
                                     const Bytes* unit, size_t word,
                                     LaneWords<Word>& out) {
    std::array<Bytes, sizeof(Word)> match{};
    const size_t first = word * kWordBits;
    for (size_t i = 0;
         i < match.size() && first + i * kChunkUnits < patterns.longest; ++i) {
      const Bytes* pattern =
        patterns.units.data() + (first + i * kChunkUnits) * patterns.planes;
      const auto collect = [&]<size_t kPlanes> IRS_FORCE_INLINE {
        for (size_t bit = 0; bit < kChunkUnits; ++bit) {
          Bytes different = unit[0] ^ pattern[bit * kPlanes];
          if constexpr (kPlanes == 2) {
            different |= unit[1] ^ pattern[bit * kPlanes + 1];
          }
          match[i] |= std::bit_cast<Bytes>(different == 0) &
                      static_cast<uint8_t>(1U << bit);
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
  LaneStrings patterns;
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
      Compiled<kIsa, LoadUnits>::Run(group.texts, at, group.planes, group.lower,
                                     group.units.data());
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

struct LaneRow {
  const uint8_t* pattern;
  const uint8_t* text;
  uint32_t pattern_size;
  uint32_t text_size;
  uint32_t at;
};

class RowOrder {
 public:
  std::span<const uint32_t> Sort(std::span<const LaneRow> rows) {
    size_t least = std::numeric_limits<size_t>::max();
    size_t most = 0;
    _keys.resize(rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      const size_t key = PatternBucket(rows[i].pattern_size) * kTextBuckets +
                         TextBucket(rows[i].text_size);
      _keys[i] = static_cast<uint32_t>(key);
      least = std::min(least, key);
      most = std::max(most, key);
    }
    _starts.assign(most - least + 2, 0);
    for (const uint32_t key : _keys) {
      ++_starts[key - least + 1];
    }
    for (size_t i = 1; i < _starts.size(); ++i) {
      _starts[i] += _starts[i - 1];
    }
    _order.resize(rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      _order[_starts[_keys[i] - least]++] = static_cast<uint32_t>(i);
    }
    return _order;
  }

 private:
  static constexpr size_t kExactBits = 6;
  static constexpr size_t kOctaveBits = 3;
  static constexpr size_t kTextBuckets =
    (size_t{1} << kExactBits) + ((32 - kExactBits) << kOctaveBits);

  static constexpr size_t TextBucket(size_t size) noexcept {
    const auto width = static_cast<size_t>(std::bit_width(size));
    if (width <= kExactBits) {
      return size;
    }
    const size_t octave = width - kExactBits - 1;
    return (size_t{1} << kExactBits) + (octave << kOctaveBits) +
           ((size >> (width - kOctaveBits - 1)) &
            ((size_t{1} << kOctaveBits) - 1));
  }

  static constexpr size_t PatternBucket(size_t size) noexcept {
    const size_t chunks = (size + kChunkUnits - 1) / kChunkUnits;
    return chunks <= kWordChunks
             ? static_cast<size_t>(std::bit_width(chunks - 1))
             : 2 + (chunks + kWordChunks - 1) / kWordChunks;
  }

  ScratchVector<uint32_t> _keys;
  std::vector<uint32_t> _starts;
  ScratchVector<uint32_t> _order;
};

template<typename Kernel>
class LaneRun {
 public:
  LaneRun(Kernel& kernel, const DistanceBatch& batch)
    : _kernel{kernel}, _batch{ConstantFirst(batch)}, _heads{batch.context} {
    _group.lower = _batch.unit == TextUnit::ByteToLower;
    if (Kernel::kSharesPattern && _batch.a.constant) {
      PrepareConstant(_batch.a[0].AsView());
    }
    if (!_shared) {
      _own.emplace();
    }
  }

  void Run() {
    if (_shared) {
      CollectConstant();
    } else {
      CollectColumns();
    }
    RunRows(_narrow_rows, 1);
    _wide_rows.reserve(_deferred.size());
    for (const uint32_t at : _deferred) {
      RunDeferred(at);
    }
    RunRows(_wide_rows, sizeof(char16_t));
  }

 private:
  static constexpr size_t kArenaUnits = size_t{1} << 16;
  static constexpr size_t kAloneStepCost = 8;
  static constexpr size_t kAloneRowCost = 128;

  void PrepareConstant(std::string_view pattern) {
    constexpr size_t kMost =
      std::min(Kernel::kMaxUnits, SharedPattern::kMaxUnits);
    if (pattern.size() / sizeof(char32_t) > kMost) {
      return;
    }
    _constant = pattern;
    _pattern_bytes = AsBytes(pattern);
    if (_batch.unit == TextUnit::Character) {
      _folded.resize(pattern.size() + kDecodeMargin);
      _pattern_bytes = {_folded.data(),
                        DecodeCharacters(pattern, _folded.data()).size};
      _pattern_units.resize(pattern.size() + kDecodeMargin);
      _pattern = DecodeCharacters(pattern, _pattern_units.data());
    } else if (_batch.unit == TextUnit::ByteToLower) {
      _folded.resize(pattern.size() + kBlock);
      _pattern_bytes = LowerInto(pattern, _folded.data());
    }
    _pattern.size = _pattern_bytes.size();
    if (_pattern.size != 0 && _pattern.size <= kMost) {
      _shared.emplace(_pattern_bytes);
    }
  }

  bool NeedsDecoding(std::string_view text) const noexcept {
    return text.size() > Kernel::kMaxUnits || !IsNarrow(_batch.unit, text);
  }

  bool IsLonger(std::string_view text, size_t most) const noexcept {
    return text.size() > most && (text.size() / sizeof(char32_t) > most ||
                                  CountUnits(_batch.unit, text) > most);
  }

  bool IsTooLong(std::string_view a, std::string_view b) const noexcept {
    return a.size() + b.size() + 2 * kDecodeMargin > kArenaUnits ||
           IsLonger(a, Kernel::kMaxUnits) || IsLonger(b, Kernel::kMaxUnits) ||
           (IsLonger(a, LanePatterns::kMaxUnits) &&
            IsLonger(b, LanePatterns::kMaxUnits));
  }

  bool AreEqual(std::string_view a, std::string_view b) const noexcept {
    return a == b && !a.empty() && !Splits(_batch.unit, a, 0);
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

  static bool IsShort(const duckdb::string_t& text) noexcept {
    return static_cast<uint32_t>(text.GetSize()) - 1 < kBlock;
  }

  static simd::U8x16 LoadShort(const duckdb::string_t& text) noexcept {
    const char* data = IRS_UNPREDICTABLE(text.IsInlined()) ? text.GetPrefix()
                                                           : text.GetPointer();
    const size_t stored =
      std::max<size_t>(text.GetSize(), duckdb::string_t::INLINE_LENGTH);
    const uint64_t end =
      absl::little_endian::Load64(data + stored - sizeof(uint64_t));
    return std::bit_cast<simd::U8x16>(simd::U64x2{
      absl::little_endian::Load64(data), end >> (8 * (kBlock - stored))});
  }

  void CollectConstant() {
    const StringArgument texts = _batch.b;
    const uint32_t* const rows = _batch.rows;
    const size_t count = _batch.count;
    const size_t constant_size = _constant.size();
    const auto constant =
      LoadBlock(AsBytes(_constant).data(), constant_size, 0);
    _group.pattern_size.fill(static_cast<uint32_t>(_pattern.size));
    size_t lane = 0;
    for (size_t i = 0; i < count; ++i) {
      const uint32_t at = rows ? rows[i] : static_cast<uint32_t>(i);
      const auto& text = texts[at];
      if (!IsShort(text)) {
        AddLongText(text.AsView(), at);
        continue;
      }
      const auto units = LoadShort(text);
      if (SettlesEqual(units, text.GetSize(), constant, constant_size, at)) {
        continue;
      }
      _short_texts[lane] = units;
      _group.text_size[lane] = static_cast<uint32_t>(text.GetSize());
      _group.at[lane] = at;
      if (++lane == kLanes) {
        RunShort(lane);
        lane = 0;
      }
    }
    if (lane != 0) {
      RunShort(lane);
    }
  }

  void CollectColumns() {
    const StringArgument patterns = _batch.a;
    const StringArgument texts = _batch.b;
    const uint32_t* const rows = _batch.rows;
    const size_t count = _batch.count;
    size_t lane = 0;
    for (size_t i = 0; i < count; ++i) {
      const uint32_t at = rows ? rows[i] : static_cast<uint32_t>(i);
      const auto& pattern = patterns[at];
      const auto& text = texts[at];
      if (!IsShort(pattern) || !IsShort(text)) {
        AddLongPair(pattern.AsView(), text.AsView(), at);
        continue;
      }
      const auto pattern_units = LoadShort(pattern);
      const auto text_units = LoadShort(text);
      if (SettlesEqual(pattern_units, pattern.GetSize(), text_units,
                       text.GetSize(), at)) {
        continue;
      }
      _short_patterns[lane] = pattern_units;
      _short_texts[lane] = text_units;
      _group.pattern_size[lane] = static_cast<uint32_t>(pattern.GetSize());
      _group.text_size[lane] = static_cast<uint32_t>(text.GetSize());
      _group.at[lane] = at;
      if (++lane == kLanes) {
        RunShort(lane);
        lane = 0;
      }
    }
    if (lane != 0) {
      RunShort(lane);
    }
  }

  void AddLongText(std::string_view text, uint32_t at) {
    if (text.empty()) {
      _kernel.OneEmpty(at, _pattern.size);
      return;
    }
    if (AreEqual(text, _constant)) {
      _kernel.BothEqual(at);
      return;
    }
    if (NeedsDecoding(text)) {
      _deferred.push_back(at);
      return;
    }
    if (!Settles(_pattern_bytes, AsBytes(text), at)) {
      AddNarrow(_pattern_bytes, AsBytes(text), at);
    }
  }

  template<typename Unit>
  bool Settles(std::span<const Unit> pattern, std::span<const Unit> text,
               uint32_t at) {
    if constexpr (Kernel::kHasLimits) {
      return _kernel.IsLimited() &&
             (_group.lower
                ? _kernel.ExceedsLimit(pattern.size(), text.size(), at)
                : _kernel.Settles(pattern, text, !_own, at));
    } else {
      return false;
    }
  }

  std::span<const char16_t> DecodeHead(std::string_view text, size_t most,
                                       TrackedBuffer& buffer) {
    constexpr size_t kUsualBytes = 3;
    size_t size = std::min(text.size(), kUsualBytes * most);
    while (size != 0 && Splits(_batch.unit, text, size)) {
      --size;
    }
    const auto units = DecodeInto<char16_t>(buffer, text.substr(0, size)).units;
    return units.first(std::min(units.size(), most));
  }

  bool HeadsExceedLimit(std::string_view a, size_t a_units, std::string_view b,
                        size_t b_units, uint32_t at) {
    const auto [shorter, longer] = std::minmax(a_units, b_units);
    const size_t head = _kernel.HeadUnits(shorter, at);
    if (head == 0) {
      return false;
    }
    const size_t gap = longer - shorter;
    const auto wanted = [&](size_t units) {
      return units == shorter ? head : head + gap;
    };
    auto a_head = _shared ? std::span<const char16_t>{_pattern_units.data(),
                                                      wanted(a_units)}
                          : DecodeHead(a, wanted(a_units), _heads.a);
    auto b_head = DecodeHead(b, wanted(b_units), _heads.b);
    if (a_units > b_units) {
      std::swap(a_head, b_head);
    }
    const size_t reached = std::min(a_head.size() + gap, b_head.size());
    return reached > gap && _kernel.ExceedsLimit(a_head.first(reached - gap),
                                                 b_head.first(reached), at);
  }

  void AddNarrow(std::span<const uint8_t> pattern,
                 std::span<const uint8_t> text, uint32_t at) {
    if (_narrow_rows.empty()) {
      _narrow_rows.reserve(_batch.count);
    }
    _narrow_rows.emplace_back(pattern.data(), text.data(),
                              static_cast<uint32_t>(pattern.size()),
                              static_cast<uint32_t>(text.size()), at);
  }

  void AddLongPair(std::string_view a, std::string_view b, uint32_t at) {
    if (a.size() > b.size()) {
      std::swap(a, b);
    }
    if constexpr (Kernel::kHasLimits) {
      if (_kernel.IsLimited() && _kernel.ExceedsLimit(a.size(), b.size(), at) &&
          !NeedsDecoding(a) && !NeedsDecoding(b)) {
        return;
      }
    }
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
      _deferred.push_back(at);
      return;
    }
    if (Settles(AsBytes(a), AsBytes(b), at)) {
      return;
    }
    if (a.size() > LanePatterns::kMaxUnits) {
      _kernel.Pair(a, b, at);
      return;
    }
    AddNarrow(AsBytes(a), AsBytes(b), at);
  }

  void RunAlone(uint32_t at) {
    _kernel.Pair(_batch.a[at].AsView(), _batch.b[at].AsView(), at);
  }

  void RunDeferred(uint32_t at) {
    std::string_view a = _shared ? std::string_view{} : _batch.a[at].AsView();
    std::string_view b = _batch.b[at].AsView();
    if constexpr (Kernel::kStripsAffixes) {
      if (!_shared) {
        StripAffixes(_batch.unit, a, b);
      }
    }
    if constexpr (Kernel::kHasLimits) {
      if (_kernel.IsLimited()) {
        const size_t a_units =
          _shared ? _pattern.size : CountUnits(_batch.unit, a);
        const size_t b_units = CountUnits(_batch.unit, b);
        if (_kernel.ExceedsLimit(a_units, b_units, at) ||
            HeadsExceedLimit(a, a_units, b, b_units, at)) {
          return;
        }
      }
    }
    if (IsTooLong(a, b)) {
      RunAlone(at);
      return;
    }
    if (_arena.size() - _arena_used < a.size() + b.size() + 2 * kDecodeMargin) {
      RunRows(_wide_rows, sizeof(char16_t));
      _wide_rows.clear();
      _arena_used = 0;
      _arena.resize(kArenaUnits);
    }
    const size_t arena_used = _arena_used;
    const char16_t* pattern_units = _pattern_units.data();
    Decoded pattern = _pattern;
    if (!_shared) {
      char16_t* units = _arena.data() + _arena_used;
      pattern_units = units;
      pattern = DecodeCharacters(a, units);
      _arena_used += pattern.size + kDecodeWindow;
    }
    char16_t* text_units = _arena.data() + _arena_used;
    const Decoded text = DecodeCharacters(b, text_units);
    _arena_used += text.size + kDecodeWindow;
    if (pattern.size == 0 || text.size == 0) {
      _kernel.OneEmpty(at, pattern.size + text.size);
      return;
    }
    LaneRow row{reinterpret_cast<const uint8_t*>(pattern_units),
                reinterpret_cast<const uint8_t*>(text_units),
                static_cast<uint32_t>(pattern.size),
                static_cast<uint32_t>(text.size), at};
    if (!_shared && row.pattern_size > row.text_size) {
      std::swap(row.pattern, row.text);
      std::swap(row.pattern_size, row.text_size);
    }
    if (!pattern.exact && !text.exact) {
      RunAlone(at);
      return;
    }
    if (Settles(std::span{pattern_units, pattern.size},
                std::span<const char16_t>{text_units, text.size}, at)) {
      _arena_used = arena_used;
      return;
    }
    _wide_rows.push_back(row);
  }

  void RunShort(size_t count) {
    std::fill(_short_texts.begin() + count, _short_texts.end(),
              _short_texts[0]);
    _group.Close(count, 1);
    if (_own) {
      std::fill(_short_patterns.begin() + count, _short_patterns.end(),
                _short_patterns[0]);
      _own->Prepare(1, _group.longest_pattern);
    }
    Bytes seen{};
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      using Load = Compiled<kIsa, LoadShortTexts>;
      Load::Run(_short_texts, _group.lower, _group.units.data(), seen);
      if (_own) {
        Load::Run(_short_patterns, _group.lower, _own->units.data(), seen);
      }
    });
    const uint64_t wide =
      _batch.unit == TextUnit::Character
        ? simd::MoveMask(seen >= kNonAscii) & (~uint64_t{0} >> (kLanes - count))
        : 0;
    if (2 * static_cast<size_t>(std::popcount(wide)) > count) {
      RunDecoded(count);
    } else {
      RunGroup();
      Defer(wide);
    }
  }

  void Defer(uint64_t lanes) {
    for (; lanes != 0; lanes &= lanes - 1) {
      _deferred.push_back(
        _group.at[static_cast<size_t>(std::countr_zero(lanes))]);
    }
  }

  void RunDecoded(size_t count) {
    constexpr size_t kSlotUnits = 24;
    if (_arena.empty()) {
      _arena.resize(kArenaUnits);
      std::fill_n(_arena.data(), 2 * kLanes * kSlotUnits, u'\0');
    }
    const auto decode = [&](const ShortTexts& texts, char16_t* slots,
                            LaneStrings& units,
                            std::array<uint32_t, kLanes>& sizes) {
      uint64_t folded = 0;
      for (size_t lane = 0; lane < kLanes; ++lane) {
        char16_t* slot = slots + (lane < count ? lane : 0) * kSlotUnits;
        units.data[lane] = reinterpret_cast<const uint8_t*>(slot);
        units.bytes[lane] = kSlotUnits * sizeof(char16_t);
        if (lane < count) {
          const Decoded decoded = DecodeShort(texts[lane], sizes[lane], slot);
          sizes[lane] = static_cast<uint32_t>(decoded.size);
          folded |= uint64_t{!decoded.exact} << lane;
        }
      }
      return folded;
    };
    uint64_t alone =
      decode(_short_texts, _arena.data(), _group.texts, _group.text_size);
    if (_own) {
      alone &= decode(_short_patterns, _arena.data() + kLanes * kSlotUnits,
                      _group.patterns, _group.pattern_size);
    } else if (_pattern.exact) {
      alone = 0;
    }
    _group.Close(count, sizeof(char16_t));
    LoadGroup();
    RunGroup();
    Defer(alone);
  }

  void LoadGroup() {
    const size_t planes = _group.planes;
    const bool lower = _group.lower;
    if (_own) {
      _own->Prepare(planes, _group.longest_pattern);
    }
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      using Load = Compiled<kIsa, LoadUnits>;
      Load::Run(_group.texts, 0, planes, lower, _group.units.data());
      for (size_t at = 0; _own && at < _group.longest_pattern; at += kBlock) {
        Load::Run(_group.patterns, at, planes, lower,
                  _own->units.data() + at * planes);
      }
    });
  }

  void RunRows(std::span<const LaneRow> rows, size_t planes) {
    if (rows.empty()) {
      return;
    }
    const auto order = _order.Sort(rows);
    const auto readable = [&](uint32_t size) -> size_t {
      return planes == 1 ? size
                         : (size * planes + kBlock - 1) / kBlock * kBlock;
    };
    for (size_t from = 0; from < order.size(); from += kLanes) {
      const size_t count = std::min(kLanes, order.size() - from);
      size_t alone_cost = 0;
      for (size_t lane = 0; lane < kLanes; ++lane) {
        const LaneRow& row = rows[order[from + (lane < count ? lane : 0)]];
        _group.pattern_size[lane] = row.pattern_size;
        _group.text_size[lane] = row.text_size;
        _group.at[lane] = row.at;
        _group.texts.data[lane] = row.text;
        _group.texts.bytes[lane] = readable(row.text_size);
        _group.patterns.data[lane] = row.pattern;
        _group.patterns.bytes[lane] = readable(row.pattern_size);
        alone_cost +=
          lane < count
            ? row.text_size * ((row.pattern_size + kWordBits - 1) / kWordBits)
            : 0;
      }
      _group.Close(count, planes);
      const size_t shape = LaneShapeAxis::Of(_group.longest_pattern);
      const size_t chunks =
        shape != kManyWords
          ? shape
          : (_group.longest_pattern + kWordBits - 1) / kWordBits * kWordChunks;
      if (alone_cost * kAloneStepCost + _group.count * kAloneRowCost <
          _group.longest_text * chunks *
            (_shared ? SharedPattern::kChunkCost : LanePatterns::kChunkCost)) {
        for (size_t lane = 0; lane < _group.count; ++lane) {
          RunAlone(_group.at[lane]);
        }
        continue;
      }
      LoadGroup();
      RunGroup();
    }
  }

  void RunGroup() {
    if (_own) {
      _kernel.Group(*_own, _group);
      return;
    }
    if constexpr (Kernel::kSharesPattern) {
      if (_group.planes == 1) {
        _kernel.Group(*_shared, _group);
        return;
      }
      if (!_shared_wide) {
        _shared_wide.emplace(
          std::span<const char16_t>{_pattern_units.data(), _pattern.size});
      }
      _kernel.Group(*_shared_wide, _group);
    }
  }

  Kernel& _kernel;
  const DistanceBatch _batch;
  std::optional<SharedPattern> _shared;
  std::optional<SharedPattern> _shared_wide;
  std::optional<LanePatterns> _own;
  std::string_view _constant;
  Decoded _pattern{.size = 0, .exact = true};
  std::span<const uint8_t> _pattern_bytes;
  ScratchVector<uint8_t> _folded;
  ScratchVector<char16_t> _pattern_units;
  std::vector<LaneRow> _narrow_rows;
  std::vector<uint32_t> _deferred;
  std::vector<LaneRow> _wide_rows;
  ScratchVector<char16_t> _arena;
  size_t _arena_used = 0;
  UnitBuffers _heads;
  RowOrder _order;
  LaneGroup _group;
  ShortTexts _short_patterns;
  ShortTexts _short_texts;
};

#pragma clang diagnostic pop

}  // namespace irs::string_distance
