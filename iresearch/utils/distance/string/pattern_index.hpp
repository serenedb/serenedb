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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/distance/string/scratch.hpp"
#include "iresearch/utils/distance/string/unit_table.hpp"
#include "iresearch/utils/distance/string/units.hpp"

namespace irs::string_distance {

template<typename Unit>
class MatchRows {
 public:
  static constexpr size_t kScratchRows = 16;
  static constexpr size_t kPadWords = kScratchRows + 1;

  static constexpr size_t Stride(size_t units) noexcept {
    return (units + kWordBits - 1) / kWordBits + kPadWords;
  }

  static constexpr size_t TableWords(size_t units) noexcept {
    return IdWords(units) +
           (LeastDense(units) == 1 ? 0 : MostDistinct(units) + 2);
  }

  static constexpr size_t MostIndexWords(size_t units) noexcept {
    return IndexWords(units,
                      std::min(units / LeastDense(units), MostDistinct(units)),
                      MostDistinct(units));
  }

  MatchRows(std::span<const Unit> text, uint64_t* table) noexcept
    : _text{text},
      _stride{Stride(text.size())},
      _ids{reinterpret_cast<Id*>(table)} {
    const size_t least_dense = LeastDense(text.size());
    if (least_dense == 1) {
      _dense = Number(text, [](size_t, size_t) IRS_FORCE_INLINE {});
      return;
    }
    Entry* const entries =
      reinterpret_cast<Entry*>(table + IdWords(text.size()));
    entries[0] = entries[1] = {};
    const size_t distinct =
      Number(text, [&](size_t id, size_t last) IRS_FORCE_INLINE {
        entries[last + 1] = {};
        ++entries[id].at;
      });
    _entries = {entries, distinct + 1};
    for (Entry& entry : _entries.subspan(1)) {
      if (entry.at >= least_dense) {
        entry = {.row = static_cast<uint32_t>(++_dense), .at = 0};
      }
    }
  }

  size_t IndexWords() const noexcept {
    const size_t distinct = _entries.empty() ? 0 : _entries.size() - 1;
    return IndexWords(_text.size(), _dense, distinct);
  }

  void Fill(uint64_t* memory) noexcept {
    const size_t words = (kScratchRows + 1 + _dense) * _stride + kPadWords;
    std::fill_n(memory, words, 0);
    _scratch = memory + kPadWords;
    _rows = _scratch + kScratchRows * _stride;
    const auto text = _text;
    const size_t stride = _stride;
    uint64_t* const rows = _rows;
    const auto add = [&](size_t row, size_t i) IRS_FORCE_INLINE {
      rows[row * stride + i / kWordBits] |= uint64_t{1} << (i % kWordBits);
    };
    if (IsDense()) {
      for (size_t i = 0; i < text.size(); ++i) {
        add(_ids.Find(text[i]), i);
      }
      return;
    }
    auto* const positions = reinterpret_cast<uint32_t*>(memory + words);
    _positions = positions;
    size_t begin = 0;
    for (Entry& entry : _entries.subspan(1)) {
      if (entry.row == 0) {
        const size_t count = entry.at;
        entry = {
          .row = static_cast<uint32_t>(_dense + 1 + begin / kGroupStep),
          .at = 0,
        };
        positions[begin + count] = kNoPosition;
        begin += (count / kGroupStep + 1) * kGroupStep;
      }
    }
    for (size_t i = 0; i < text.size(); ++i) {
      Entry& entry = _entries[_ids.Find(text[i])];
      if (entry.row <= _dense) {
        add(entry.row, i);
      } else {
        positions[GroupOf(entry) + entry.at++] = static_cast<uint32_t>(i);
      }
    }
  }

  void Rewind() noexcept {
    for (Entry& entry : _entries) {
      entry.at = 0;
    }
  }

  template<bool kDense>
  IRS_FORCE_INLINE const uint64_t* Load(Unit unit, size_t scratch, size_t first,
                                        size_t last) noexcept {
    const size_t id = _ids.Find(unit);
    if constexpr (kDense) {
      return _rows + id * _stride;
    } else {
      Entry& entry = _entries[id];
      return entry.row <= _dense
               ? _rows + size_t{entry.row} * _stride
               : LoadRare(entry, unit, _scratch + scratch * _stride, first,
                          last + 1);
    }
  }

  bool IsDense() const noexcept { return _entries.empty(); }

  size_t Size() const noexcept { return _text.size(); }

  size_t Words() const noexcept { return _stride - kPadWords; }

 private:
  static constexpr size_t kLeastDenseRows = 256;
  static constexpr size_t kDenseWords = size_t{1} << 17;
  static constexpr size_t kMostPerWord = 4;
  static constexpr size_t kGroupStep = 2;
  static constexpr auto kNoPosition = std::numeric_limits<uint32_t>::max();

  using Id = WordOf<std::max(sizeof(Unit), sizeof(uint16_t))>;
  using Ids = UnitTable<Unit, Id>;

  struct Entry {
    uint32_t row;
    uint32_t at;
  };

  size_t GroupOf(const Entry& entry) const noexcept {
    return (entry.row - _dense - 1) * kGroupStep;
  }

  IRS_NO_INLINE const uint64_t* LoadRare(Entry& entry, Unit unit, uint64_t* row,
                                         size_t first, size_t last) noexcept {
    const size_t words = last - first + 1;
    std::fill_n(row + first, words, 0);
    const uint32_t* const group = _positions + GroupOf(entry);
    const uint32_t* position = group + entry.at;
    while (*position < first * kWordBits) {
      ++position;
    }
    entry.at = static_cast<uint32_t>(position - group);
    const size_t end = std::min<size_t>((last + 1) * kWordBits, kNoPosition);
    for (size_t left = kMostPerWord * words; *position < end;
         ++position, --left) {
      size_t word = *position / kWordBits;
      if (left == 0) {
        for (; word <= last; ++word) {
          row[word] = Equal(word, unit);
        }
        break;
      }
      row[word] |= uint64_t{1} << (*position % kWordBits);
    }
    return row;
  }

  uint64_t Equal(size_t word, Unit unit) const noexcept {
    using Lane = WordOf<sizeof(Unit)>;
    const size_t begin = word * kWordBits;
    if (begin + kWordBits <= _text.size()) {
      return simd::MoveMask(simd::Load<simd::Vec<Lane, kWordBits>>(
                              _text.data() + begin) == static_cast<Lane>(unit));
    }
    uint64_t equal = 0;
    for (size_t i = begin; i < _text.size(); ++i) {
      equal |= uint64_t{_text[i] == unit} << (i - begin);
    }
    return equal;
  }

  template<typename F>
  IRS_FORCE_INLINE size_t Number(std::span<const Unit> text, F&& f) noexcept {
    size_t distinct = 0;
    for (const Unit unit : text) {
      Id& id = _ids[unit];
      distinct += id == 0;
      const size_t number = id == 0 ? distinct : id;
      id = static_cast<Id>(number);
      f(number, distinct);
    }
    return distinct;
  }

  static constexpr size_t MostDistinct(size_t units) noexcept {
    return std::min<size_t>(units, sizeof(Unit) == 1 ? 0x100
                                   : sizeof(Unit) == sizeof(char16_t)
                                     ? 0xFFFF
                                     : 0x110000);
  }

  static constexpr size_t LeastDense(size_t units) noexcept {
    return units / std::max(kLeastDenseRows, kDenseWords / Stride(units)) + 1;
  }

  static constexpr size_t IdWords(size_t units) noexcept {
    return WordsFor<Id>(Ids::Values(units));
  }

  static constexpr size_t IndexWords(size_t units, size_t dense,
                                     size_t distinct) noexcept {
    return (kScratchRows + 1 + dense) * Stride(units) + kPadWords +
           (LeastDense(units) == 1
              ? 0
              : WordsFor<uint32_t>(units + kGroupStep * distinct));
  }

  std::span<const Unit> _text;
  size_t _stride;
  size_t _dense = 0;
  Ids _ids;
  std::span<Entry> _entries;
  uint64_t* _scratch = nullptr;
  uint64_t* _rows = nullptr;
  const uint32_t* _positions = nullptr;
};

}  // namespace irs::string_distance
