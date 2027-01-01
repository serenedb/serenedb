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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <span>
#include <string_view>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/distance/string/lanes.hpp"
#include "iresearch/utils/distance/string/scratch.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs {
namespace string_distance {
namespace {

template<TextUnit kUnit>
using ByteSet = std::array<uint64_t, kUnit == TextUnit::Character ? 2 : 4>;

template<TextUnit kUnit>
IRS_FORCE_INLINE ByteSet<kUnit> CollectBytes(
  std::span<const uint8_t> text) noexcept {
  constexpr size_t kStep = sizeof(uint64_t);
  using Lanes = simd::Vec<uint64_t, kStep>;
  ByteSet<kUnit> set;
  std::array<Lanes, set.size()> words{};
  const auto add = [&](uint64_t bytes) IRS_FORCE_INLINE {
    const auto units = std::bit_cast<simd::U8x8>(bytes);
    const auto lanes = __builtin_convertvector(
      kUnit == TextUnit::ByteToLower ? ToLower(units) : units, Lanes);
    const Lanes bits = (Lanes{} + 1) << (lanes & (kWordBits - 1));
    const Lanes index = lanes / kWordBits;
    for (size_t word = 0; word < words.size(); ++word) {
      words[word] |= bits & std::bit_cast<Lanes>(index == uint64_t{word});
    }
  };
  const uint8_t* data = text.data();
  const size_t size = text.size();
  if (size < kStep) {
    if (size == 0) {
      return {};
    }
    const uint64_t repeated = data[0] * uint64_t{0x0101010101010101};
    add(LoadPartial64(data, size) | (repeated << (8 * size)));
  } else {
    for (size_t at = 0; at + kStep < size; at += kStep) {
      add(absl::little_endian::Load64(data + at));
    }
    add(absl::little_endian::Load64(data + size - kStep));
  }
  for (size_t word = 0; word < words.size(); ++word) {
    set[word] = __builtin_reduce_or(words[word]);
  }
  return set;
}

template<typename Set>
IRS_FORCE_INLINE double Overlap(const Set& a, const Set& b) noexcept {
  int common = 0;
  int all = 0;
  for (size_t word = 0; word < a.size(); ++word) {
    common += std::popcount(a[word] & b[word]);
    all += std::popcount(a[word] | b[word]);
  }
  return all == 0 ? 1 : static_cast<double>(common) / static_cast<double>(all);
}

class CharacterSets {
 public:
  IRS_FORCE_INLINE double Overlap(std::string_view a, bool constant,
                                  std::string_view b) {
    if (!_ready) {
      _codes.Clear();
      _a = Load(a, _a_units);
      _a_distinct = 0;
      _marked = false;
      _ready = constant;
      _a_codes = _codes.count;
    }
    _codes.count = _a_codes;
    const auto short_b = _a.empty() ? _a : Load(b, _b_units);
    if (short_b.empty()) {
      return OverlapLong(a, b);
    }
    if (std::max(_a.size(), short_b.size()) <= kBlock) {
      return OverlapShort(short_b);
    }
    std::array<char16_t, kWordBits / sizeof(char16_t)> a_memory;
    std::array<char16_t, kWordBits / sizeof(char16_t)> b_memory;
    return WithFolded(
      _a, short_b, a_memory.data(), b_memory.data(),
      [&]<typename Unit>(std::span<const Unit> x, std::span<const Unit> y)
        IRS_FORCE_INLINE {
          if constexpr (sizeof(Unit) == 1) {
            return string_distance::Overlap(CollectBytes<TextUnit::Byte>(x),
                                            CollectBytes<TextUnit::Byte>(y));
          } else {
            return OverlapShort(y);
          }
        });
  }

 private:
  static constexpr uint32_t kLowCharacters = 0x1000;
  static constexpr uint32_t kSupplementary = 0x10000;
  static constexpr uint32_t kCharacters = 0x110000;
  static constexpr size_t kShortBytes = kWordBits * sizeof(char32_t);

  using Units = std::array<char16_t, kShortBytes + kDecodeMargin>;

  static constexpr UnitRange kAscii{.low = 0, .high = kNonAscii - 1};

  template<typename F>
  IRS_FORCE_INLINE static void ForEachWord(
    const std::array<UnitRange, 3>& ranges, F&& f) noexcept {
    for (const auto [low, high] : ranges) {
      for (size_t word = low / kWordBits; word <= high / kWordBits; ++word) {
        f(word);
      }
    }
  }

  static UnitRange Intersect(const UnitRange& a, const UnitRange& b) noexcept {
    return {.low = std::max(a.low, b.low), .high = std::min(a.high, b.high)};
  }

  struct Marks {
    size_t distinct = 0;
    size_t common = 0;
    UnitRange basic{.low = kNonAscii, .high = kSupplementary - 1};
    UnitRange supplementary;
    std::array<uint64_t, kCharacters / kWordBits> seen;

    IRS_FORCE_INLINE void Clear() noexcept {
      ForEachWord({kAscii, basic, supplementary},
                  [&](size_t word) IRS_FORCE_INLINE { seen[word] = 0; });
      basic = {};
      supplementary = {};
      distinct = 0;
      common = 0;
    }
  };

  std::span<const char16_t> Load(std::string_view text, Units& units) noexcept {
    if (text.size() > kWordBits &&
        (text.size() > kShortBytes ||
         CountUnits(TextUnit::Character, text) > kWordBits)) {
      return {};
    }
    return LoadUnits<char16_t>(TextUnit::Character, text, units.data(),
                               {.codes = &_codes, .side = Side::Pattern});
  }

  template<typename F>
  IRS_FORCE_INLINE static size_t ForEachDistinct(
    std::span<const char16_t> units, F&& f) noexcept {
    size_t distinct = 0;
    Resolve<UnitLanesAxis>(units.size(), [&]<size_t kUnits> IRS_FORCE_INLINE {
      const auto all = simd::Load<simd::Vec<uint16_t, kUnits>>(units.data());
      for (size_t i = 0; i < units.size(); ++i) {
        const uint64_t same{simd::MoveMask(all == uint16_t{units[i]})};
        const bool fresh = std::countr_zero(same) == static_cast<int>(i);
        distinct += fresh;
        f(units[i], fresh);
      }
    });
    return distinct;
  }

  IRS_FORCE_INLINE double OverlapShort(
    std::span<const char16_t> units) noexcept {
    if (_a_distinct == 0) {
      _a_distinct = ForEachDistinct(_a, [](char16_t, bool) IRS_FORCE_INLINE {});
    }
    const uint64_t rows = ~uint64_t{0} >> (kWordBits - _a.size());
    size_t common = 0;
    const size_t distinct =
      Resolve<UnitLanesAxis>(_a.size(), [&]<size_t kUnits> IRS_FORCE_INLINE {
        const auto all = simd::Load<simd::Vec<uint16_t, kUnits>>(_a.data());
        return ForEachDistinct(
          units, [&](char16_t unit, bool fresh) IRS_FORCE_INLINE {
            const uint64_t same{simd::MoveMask(all == uint16_t{unit})};
            common += fresh & ((same & rows) != 0);
          });
      });
    return Ratio(common, _a_distinct + distinct - common);
  }

  static double Ratio(size_t common, size_t all) noexcept {
    return all == 0 ? 1
                    : static_cast<double>(common) / static_cast<double>(all);
  }

  template<bool kSecond, typename Unit>
  IRS_FORCE_INLINE void MarkWindow(std::string_view window) noexcept {
    Marks& marks = kSecond ? _in_b : _in_a;
    std::array<Unit, kWindowBytes + kDecodeMargin> memory;
    auto units =
      LoadUnits(TextUnit::Character, window, memory.data(), UnitCodes<Unit>{});
    marks.basic.Add(units, kNonAscii, kSupplementary - 1);
    if constexpr (sizeof(Unit) == sizeof(char32_t)) {
      marks.supplementary.Add(units, kSupplementary, kCharacters - 1);
      if (!_covers_supplementary) {
        for (auto* seen : {&_in_a.seen, &_in_b.seen}) {
          std::fill(seen->begin() + kSupplementary / kWordBits, seen->end(), 0);
        }
        _covers_supplementary = true;
      }
    }
    const auto low = static_cast<size_t>(
      absl::c_count_if(units, [](Unit unit) { return unit < kLowCharacters; }));
    size_t distinct = 0;
    size_t common = 0;
    if (2 * low > units.size()) {
      size_t left = 0;
      if (low == units.size()) {
        for (const Unit unit : units) {
          _low[unit] = 1;
        }
      } else {
        for (const Unit unit : units) {
          _low[std::min<uint32_t>(unit, kLowCharacters)] = 1;
          memory[left] = unit;
          left += unit >= kLowCharacters;
        }
      }
      units = units.first(left);
      ForEachWord(
        {kAscii,
         Intersect(marks.basic, {.low = 0, .high = kLowCharacters - 1})},
        [&](size_t word) IRS_FORCE_INLINE {
          uint8_t* const block = _low.data() + word * kWordBits;
          const uint64_t bits{
            simd::MoveMask(simd::Load<Bytes>(block) != uint8_t{0})};
          simd::Store(block, Bytes{});
          const uint64_t fresh = bits & ~marks.seen[word];
          distinct += static_cast<size_t>(std::popcount(fresh));
          if constexpr (kSecond) {
            common +=
              static_cast<size_t>(std::popcount(fresh & _in_a.seen[word]));
          }
          marks.seen[word] |= bits;
        });
    }
    for (const uint32_t unit : units) {
      uint64_t& word = marks.seen[unit / kWordBits];
      const uint32_t bit = unit % kWordBits;
      const uint64_t fresh = ~(word >> bit) & 1;
      distinct += fresh;
      if constexpr (kSecond) {
        common += fresh & (_in_a.seen[unit / kWordBits] >> bit);
      }
      word |= uint64_t{1} << bit;
    }
    marks.distinct += distinct;
    marks.common += common;
  }

  template<bool kSecond>
  void Mark(std::string_view text) noexcept {
    (kSecond ? _in_b : _in_a).Clear();
    while (!text.empty()) {
      const auto window = TakeWindow(TextUnit::Character, text, kWindowBytes);
      if (HasSupplementary(window)) {
        MarkWindow<kSecond, char32_t>(window);
      } else {
        MarkWindow<kSecond, char16_t>(window);
      }
    }
  }

  double OverlapLong(std::string_view a, std::string_view b) noexcept {
    if (!_marked) {
      Mark<false>(a);
      _marked = true;
    }
    Mark<true>(b);
    return Ratio(_in_b.common, _in_a.distinct + _in_b.distinct - _in_b.common);
  }
  size_t _a_codes = 0;
  size_t _a_distinct = 0;
  std::span<const char16_t> _a;
  SupplementaryCodes _codes;
  Units _a_units;
  Units _b_units;
  std::array<uint8_t, kLowCharacters + 1> _low{};
  bool _ready = false;
  bool _marked = false;
  bool _covers_supplementary = false;
  Marks _in_a;
  Marks _in_b;
};

IRS_FORCE_INLINE void CompareCharacters(CharacterSets& characters,
                                        std::string_view a, bool constant,
                                        std::string_view b, double* out) {
  *out = characters.Overlap(a, constant, b);
}

template<Isa kIsa, TextUnit kUnit, bool kScattered>
IRS_FORCE_INLINE void CompareRows(const DistanceBatch& batch, double* out) {
  const DistanceBatch ordered = ConstantFirst(batch);
  CharacterSets characters;
  InterruptBudget budget{ordered.context};
  ByteSet<kUnit> bytes;
  bool narrow = false;
  bool ready = false;
  for (size_t i = 0; i < ordered.count; ++i) {
    if constexpr (kScattered) {
      ordered.PrefetchAhead(i);
    }
    const uint32_t at = ordered.RowAt(i);
    const auto x = ordered.a[at].AsView();
    const auto y = ordered.b[at].AsView();
    if (!ready) {
      narrow = IsNarrow(kUnit, x);
      if (narrow) {
        bytes = CollectBytes<kUnit>(AsBytes(x));
      }
      ready = ordered.a.constant;
    }
    if (kUnit != TextUnit::Character || (narrow && IsNarrow(kUnit, y))) {
      out[at] = Overlap(bytes, CollectBytes<kUnit>(AsBytes(y)));
    } else {
      Compiled<kIsa, CompareCharacters>::Run(characters, x, ordered.a.constant,
                                             y, out + at);
    }
    budget.Spend((x.size() + y.size()) / kWordChunks);
  }
}

}  // namespace
}  // namespace string_distance

void JaccardSimilarities(const DistanceBatch& batch, double* out) {
  Resolve<string_distance::IsaAxis>(
    HasAvx512(), [&]<string_distance::Isa kIsa> {
      Resolve(batch.unit, [&]<TextUnit kUnit> {
        Resolve(batch.IsScattered(), [&]<bool kScattered> {
          string_distance::Compiled<
            kIsa,
            string_distance::CompareRows<kIsa, kUnit, kScattered>>::Run(batch,
                                                                        out);
        });
      });
    });
}

}  // namespace irs
