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

#include <absl/base/internal/endian.h>

#include <array>
#include <bit>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/string_distance/lanes.hpp"
#include "iresearch/utils/string_distance/pattern_index.hpp"
#include "iresearch/utils/string_distance/units.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs {
namespace string_distance {
namespace {

template<TextUnit kUnit>
using ByteSet = std::array<uint64_t, kUnit == TextUnit::Character ? 2 : 4>;

template<TextUnit kUnit>
IRS_FORCE_INLINE ByteSet<kUnit> CollectBytes(std::string_view text) noexcept {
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
  const uint8_t* data = AsBytes(text).data();
  const size_t size = text.size();
  if (size < kStep) {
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
  return static_cast<double>(common) / static_cast<double>(all);
}

class CharacterSets {
 public:
  explicit CharacterSets(duckdb::ClientContext* context) : _buffer{context} {}

  void SetFirst(std::string_view text) {
    ++_first;
    _distinct = 0;
    for (const char32_t unit : Decode(text)) {
      Mark& mark = _marks[_slots.Slot(unit)];
      _distinct += mark.first != _first;
      mark.first = _first;
    }
  }

  double CompareWith(std::string_view text) {
    ++_second;
    uint64_t common = 0;
    uint64_t all = _distinct;
    for (const char32_t unit : Decode(text)) {
      Mark& mark = _marks[_slots.Slot(unit)];
      const bool fresh = mark.second != _second;
      const bool shared = mark.first == _first;
      common += fresh && shared;
      all += fresh && !shared;
      mark.second = _second;
    }
    return all == 0 ? 0
                    : static_cast<double>(common) / static_cast<double>(all);
  }

 private:
  struct Mark {
    uint32_t first;
    uint32_t second;
  };

  std::span<const char32_t> Decode(std::string_view text) {
    const auto units = DecodeInto<char32_t>(_buffer, text).units;
    _slots.Cover(units);
    _marks.resize(_slots.Count());
    return units;
  }

  TrackedBuffer _buffer;
  UnitSlots<char32_t> _slots;
  std::vector<Mark> _marks;
  uint64_t _distinct = 0;
  uint32_t _first = 0;
  uint32_t _second = 0;
};

template<TextUnit kUnit>
IRS_FORCE_INLINE void CompareRows(const DistanceBatch& batch, double* out) {
  const auto [unit, a, b, rows, count, context] = ConstantFirst(batch);
  CharacterSets characters{context};
  InterruptBudget budget{context};
  ByteSet<kUnit> bytes;
  bool narrow = false;
  bool bytes_ready = false;
  bool characters_ready = false;
  for (size_t i = 0; i < count; ++i) {
    const size_t at = rows ? rows[i] : i;
    const auto x = a[at].AsView();
    const auto y = b[at].AsView();
    if (!bytes_ready) {
      narrow = IsNarrow(kUnit, x);
      if (narrow) {
        bytes = CollectBytes<kUnit>(x);
      }
      bytes_ready = a.constant;
    }
    if (narrow && IsNarrow(kUnit, y)) {
      out[at] = Overlap(bytes, CollectBytes<kUnit>(y));
    } else {
      if (!characters_ready) {
        characters.SetFirst(x);
        characters_ready = a.constant;
      }
      out[at] = characters.CompareWith(y);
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
        string_distance::Compiled<
          kIsa, string_distance::CompareRows<kUnit>>::Run(batch, out);
      });
    });
}

}  // namespace irs
