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
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/utils/string_distance/scratch.hpp"
#include "iresearch/utils/string_distance/units.hpp"

namespace irs::string_distance {

template<typename Unit, typename Value>
class UnitTable {
 public:
  static constexpr size_t Values(size_t units) noexcept {
    return kPages == 0 ? kPageUnits
                       : (std::min(units, kPages) + 2) * kPageUnits;
  }

  explicit UnitTable(Value* values) noexcept : _values{values} {
    std::fill_n(_values, (kPages == 0 ? 1 : 2) * kPageUnits, Value{});
  }

  IRS_FORCE_INLINE Value& operator[](Unit unit) noexcept {
    if constexpr (kPages == 0) {
      return _values[unit];
    } else {
      uint16_t& page = _pages[unit / kPageUnits];
      _used += page == 0;
      page = page == 0 ? static_cast<uint16_t>(_used) : page;
      std::fill_n(_values + (_used + 1) * kPageUnits, kPageUnits, Value{});
      return _values[size_t{page} * kPageUnits + unit % kPageUnits];
    }
  }

  IRS_FORCE_INLINE Value& Find(Unit unit) const noexcept {
    if constexpr (kPages == 0) {
      return _values[unit];
    } else {
      return _values[size_t{_pages[unit / kPageUnits]} * kPageUnits +
                     unit % kPageUnits];
    }
  }

 private:
  static constexpr size_t kPageUnits =
    sizeof(Unit) == sizeof(char16_t) ? 32 : 256;
  static constexpr size_t kPages =
    sizeof(Unit) == 1
      ? 0
      : (sizeof(Unit) == sizeof(char16_t) ? 0x10000 : 0x110000) / kPageUnits;

  Value* _values;
  size_t _used = 0;
  std::array<uint16_t, kPages> _pages{};
};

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
                      std::min(units / LeastDense(units), MostDistinct(units)));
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
        ++entries[id].last;
      });
    _entries = entries;
    for (size_t id = 1; id <= distinct; ++id) {
      const bool dense = _entries[id].last >= least_dense;
      _dense += dense;
      _entries[id] = {.row = dense ? static_cast<uint32_t>(_dense) : 0,
                      .last = 0};
    }
  }

  size_t IndexWords() const noexcept {
    return IndexWords(_text.size(), _dense);
  }

  void Fill(uint64_t* memory) noexcept {
    const size_t words = (kScratchRows + 1 + _dense) * _stride + kPadWords;
    std::fill_n(memory, words, 0);
    _scratch = memory + kPadWords;
    _rows = _scratch + kScratchRows * _stride;
    _next = reinterpret_cast<uint32_t*>(memory + words);
    _loaded.fill(0);
    const auto text = _text;
    const size_t stride = _stride;
    uint64_t* const rows = _rows;
    for (size_t i = 0; i < text.size(); ++i) {
      size_t row = _ids.Find(text[i]);
      if (_entries) {
        Entry& entry = _entries[row];
        if (entry.row == 0) {
          _next[i + 1] = entry.last;
          entry.last = static_cast<uint32_t>(i + 1);
          continue;
        }
        row = entry.row;
      }
      rows[row * stride + i / kWordBits] |= uint64_t{1} << (i % kWordBits);
    }
  }

  IRS_FORCE_INLINE const uint64_t* Load(Unit unit, size_t scratch) noexcept {
    const size_t id = _ids.Find(unit);
    if (!_entries) {
      return _rows + id * _stride;
    }
    const Entry& found = _entries[id];
    if (found.row != 0) {
      return _rows + found.row * _stride;
    }
    uint64_t* row = _scratch + scratch * _stride;
    for (uint32_t at = _loaded[scratch]; at != 0; at = _next[at]) {
      row[(at - 1) / kWordBits] = 0;
    }
    _loaded[scratch] = found.last;
    for (uint32_t at = found.last; at != 0; at = _next[at]) {
      row[(at - 1) / kWordBits] |= uint64_t{1} << ((at - 1) % kWordBits);
    }
    return row;
  }

  size_t Size() const noexcept { return _text.size(); }

  size_t Words() const noexcept { return _stride - kPadWords; }

 private:
  static constexpr size_t kLeastDenseRows = 256;
  static constexpr size_t kDenseWords = size_t{1} << 17;

  using Id = WordOf<std::max(sizeof(Unit), sizeof(uint16_t))>;
  using Ids = UnitTable<Unit, Id>;

  struct Entry {
    uint32_t row;
    uint32_t last;
  };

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

  static constexpr size_t IndexWords(size_t units, size_t dense) noexcept {
    return (kScratchRows + 1 + dense) * Stride(units) + kPadWords +
           (LeastDense(units) == 1 ? 0 : WordsFor<uint32_t>(units + 1));
  }

  std::span<const Unit> _text;
  size_t _stride;
  size_t _dense = 0;
  Ids _ids;
  Entry* _entries = nullptr;
  uint64_t* _scratch = nullptr;
  uint64_t* _rows = nullptr;
  uint32_t* _next = nullptr;
  std::array<uint32_t, kScratchRows> _loaded;
};

}  // namespace irs::string_distance
