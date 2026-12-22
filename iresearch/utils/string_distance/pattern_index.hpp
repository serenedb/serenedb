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
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/string_distance/units.hpp"

namespace irs::string_distance {

template<typename Unit>
class UnitSlots {
 public:
  void Cover(std::span<const Unit> units) {
    if constexpr (sizeof(Unit) != 1) {
      if (_pages.empty()) {
        _pages.resize((0x10FFFF + 1) / kPageUnits);
      }
      for (const Unit unit : units) {
        uint32_t& page = _pages[unit / kPageUnits];
        if (page == 0) {
          page = _count;
          _count += kPageUnits;
        }
      }
    }
  }

  IRS_FORCE_INLINE uint32_t Slot(Unit unit) const noexcept {
    if constexpr (sizeof(Unit) != 1) {
      return _pages[unit / kPageUnits] + unit % kPageUnits;
    } else {
      return unit;
    }
  }

  size_t Count() const noexcept { return _count; }

 private:
  static constexpr uint32_t kPageUnits = 256;

  uint32_t _count = kPageUnits;
  std::vector<uint32_t> _pages;
};

template<typename Unit>
class UnitPositions {
 public:
  explicit UnitPositions(duckdb::ClientContext* context)
    : _next_buffer{context} {}

  void Build(std::span<const Unit> pattern) {
    _slots.Cover(pattern);
    _first.resize(_slots.Count());
    _next = _next_buffer.Reserve<uint32_t>(pattern.size() + 1);
    _next[0] = 0;
    for (size_t at = pattern.size(); at != 0; --at) {
      uint32_t& first = _first[Slot(pattern[at - 1])];
      _next[at] = first;
      first = static_cast<uint32_t>(at);
    }
  }

  void Clear(std::span<const Unit> pattern) noexcept {
    if constexpr (sizeof(Unit) == 1) {
      absl::c_fill(_first, 0);
    } else {
      for (const Unit unit : pattern) {
        _first[Slot(unit)] = 0;
      }
    }
  }

  IRS_FORCE_INLINE uint32_t Slot(Unit unit) const noexcept {
    return _slots.Slot(unit);
  }

  uint32_t* First() noexcept { return _first.data(); }

  const uint32_t* Next() const noexcept { return _next; }

 private:
  UnitSlots<Unit> _slots;
  TrackedBuffer _next_buffer;
  uint32_t* _next = nullptr;
  std::vector<uint32_t> _first;
};

template<typename Unit>
class MatchRows {
 public:
  static constexpr size_t kScratchRows = 16;
  static constexpr size_t kPadWords = kScratchRows + 1;

  explicit MatchRows(duckdb::ClientContext* context)
    : _next_buffer{context}, _word_buffer{context} {}

  void Build(std::span<const Unit> pattern) {
    _pattern = pattern;
    _words = (pattern.size() + kWordBits - 1) / kWordBits;
    _stride = _words + kPadWords;
    _slots.Cover(pattern);
    _units.resize(_slots.Count());
    const size_t least_dense =
      pattern.size() / std::max(kLeastDenseRows, kDenseWords / _stride) + 1;
    size_t rows = kScratchRows;
    for (const Unit unit : pattern) {
      rows += ++_units[_slots.Slot(unit)].count == least_dense;
    }
    const size_t total = rows * _stride + kPadWords;
    _data = _word_buffer.Reserve<uint64_t>(total);
    std::fill_n(_data, total, 0);
    _data += kPadWords;
    if (least_dense != 1) {
      _next = _next_buffer.Reserve<uint32_t>(pattern.size() + 1);
    }
    uint64_t* unused = _data + kScratchRows * _stride;
    for (size_t i = 0; i < pattern.size(); ++i) {
      auto& unit = _units[_slots.Slot(pattern[i])];
      if (unit.count < least_dense) {
        _next[i + 1] = unit.last;
        unit.last = static_cast<uint32_t>(i + 1);
        continue;
      }
      if (!unit.row) {
        unit.row = unused;
        unused += _stride;
      }
      unit.row[i / kWordBits] |= uint64_t{1} << (i % kWordBits);
    }
    _loaded.fill(0);
  }

  void Clear() noexcept {
    if constexpr (sizeof(Unit) == 1) {
      absl::c_fill(_units, UnitRow{});
    } else {
      for (const Unit unit : _pattern) {
        _units[_slots.Slot(unit)] = {};
      }
    }
  }

  IRS_FORCE_INLINE const uint64_t* Load(Unit unit, size_t scratch) noexcept {
    const UnitRow& found = _units[_slots.Slot(unit)];
    if (found.row) {
      return found.row;
    }
    uint64_t* row = _data + scratch * _stride;
    for (uint32_t at = _loaded[scratch]; at != 0; at = _next[at]) {
      row[(at - 1) / kWordBits] = 0;
    }
    _loaded[scratch] = found.last;
    for (uint32_t at = found.last; at != 0; at = _next[at]) {
      row[(at - 1) / kWordBits] |= uint64_t{1} << ((at - 1) % kWordBits);
    }
    return row;
  }

  size_t Size() const noexcept { return _pattern.size(); }

  size_t Words() const noexcept { return _words; }

 private:
  static constexpr size_t kLeastDenseRows = 256;
  static constexpr size_t kDenseWords = size_t{1} << 17;

  struct UnitRow {
    uint64_t* row = nullptr;
    uint32_t count = 0;
    uint32_t last = 0;
  };

  UnitSlots<Unit> _slots;
  std::vector<UnitRow> _units;
  std::span<const Unit> _pattern;
  TrackedBuffer _next_buffer;
  TrackedBuffer _word_buffer;
  uint32_t* _next = nullptr;
  uint64_t* _data = nullptr;
  size_t _words = 0;
  size_t _stride = 0;
  std::array<uint32_t, kScratchRows> _loaded;
};

}  // namespace irs::string_distance
