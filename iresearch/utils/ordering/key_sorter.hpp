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
#include <numeric>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/key_bits.hpp"
#include "iresearch/utils/ordering/key_plan.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::ordering {

template<typename Values>
class PositionKeys : public InlineKeys {
 public:
  using Source = typename Values::Source;

  static constexpr bool kOrdersTiedWords = true;
  static constexpr bool kLoadsWords = true;

  PositionKeys(const Values& values, std::span<const Source> sources,
               const KeyBits& bits, size_t begin, uint32_t position_bits)
    : _values{&values},
      _sources{sources.data()},
      _bits{&bits},
      _begin{begin},
      _position_bits{position_bits} {}

  size_t Position(uint64_t entry) const {
    return entry & ((uint64_t{1} << _position_bits) - 1);
  }

  void Fill(uint64_t* entries, size_t n) const {
    Pack(entries, n, [](size_t i) { return i; });
  }

  void FillKeys(uint64_t* keys, size_t n) const {
    Pack(keys, n, [](size_t) { return uint64_t{0}; });
  }

  uint64_t Word(uint64_t entry, size_t) const {
    return entry >> _position_bits;
  }

  bool WordLess(uint64_t lhs, uint64_t rhs) const { return lhs < rhs; }

  bool LastForAll(size_t depth) const { return depth + 1 == _bits->Levels(); }
  bool Last(uint64_t, size_t depth) const { return LastForAll(depth); }

  void Load(uint64_t* entries, size_t n, size_t depth) const {
    const auto load = [&](KeyBits::Field field, uint64_t kept) {
      field.left += _position_bits;
      _values->With(_sources[field.word], [&](auto word_of) {
        for (size_t i = 0; i < n; ++i) {
          entries[i] = (entries[i] & kept) |
                       field.Of(word_of(_begin + Position(entries[i])));
        }
      });
    };
    const auto fields = _bits->Level(depth);
    load(fields.front(), (uint64_t{1} << _position_bits) - 1);
    for (const KeyBits::Field& field : fields.subspan(1)) {
      load(field, ~uint64_t{0});
    }
  }

  size_t SkipShared(uint64_t* entries, size_t n, size_t depth) const {
    Load(entries, n, depth + 1);
    return depth + 1;
  }

  auto LessFrom(size_t depth) const {
    return [keys = *this, depth](uint64_t lhs, uint64_t rhs) {
      if ((lhs ^ rhs) >> keys._position_bits != 0 || keys.LastForAll(depth))
        [[likely]] {
        return lhs < rhs;
      }
      keys.LoadDifference(lhs, rhs, depth);
      return lhs < rhs;
    };
  }

  bool Tied(uint64_t lhs, uint64_t rhs) const {
    return !LoadDifference(lhs, rhs, 0);
  }

 private:
  template<typename Start>
  void Pack(uint64_t* entries, size_t n, Start start_of) const {
    const auto fill = [&](KeyBits::Field field, auto start) {
      field.left += _position_bits;
      _values->With(_sources[field.word], [&](auto word_of) {
        std::array<uint64_t, 512> words;
        for (size_t begin = 0; begin < n; begin += words.size()) {
          const size_t count = std::min(n - begin, words.size());
          for (size_t i = 0; i < count; ++i) {
            words[i] = word_of(_begin + begin + i);
          }
          for (size_t i = 0; i < count; ++i) {
            entries[begin + i] = start(begin + i) | field.Of(words[i]);
          }
        }
      });
    };
    const auto fields = _bits->Level(0);
    SDB_ASSERT(!fields.empty());
    fill(fields.front(), start_of);
    for (const KeyBits::Field& field : fields.subspan(1)) {
      fill(field, [&](size_t i) { return entries[i]; });
    }
  }

  bool LoadDifference(uint64_t& lhs, uint64_t& rhs, size_t depth) const {
    while ((lhs ^ rhs) >> _position_bits == 0) {
      if (++depth == _bits->Levels()) {
        return false;
      }
      Load(&lhs, 1, depth);
      Load(&rhs, 1, depth);
    }
    return true;
  }

  const Values* _values;
  const Source* _sources;
  const KeyBits* _bits;
  size_t _begin;
  uint32_t _position_bits;
};

struct SortBuffers {
  SortBuffer<uint64_t> entries;
  SortBuffer<WordRow> items;
};

template<typename Values>
class KeySorter {
 public:
  using Source = typename Values::Source;

  KeySorter(Values values, std::span<const KeyPart<Source>> parts, size_t rows);

  template<typename Row>
  IRS_FORCE_INLINE bool SortFew(size_t begin, size_t n, Row* rows) {
    SDB_ASSERT(n != 0);
    if (n > kFewRows || _key_bits == 0) {
      return false;
    }
    if (begin < _ahead_begin || begin + n > _ahead_end) [[unlikely]] {
      FillAhead(begin, n);
    }
    const uint64_t* const keys = _ahead.data() + (begin - _ahead_begin);
    const bool ties_are_open = _key_bits > 64;
    if (n <= 2) {
      if (n == 1 || keys[0] == keys[1]) {
        return n == 1 || !ties_are_open;
      }
      const bool swaps = keys[1] < keys[0];
      const Row first = rows[0];
      rows[0] = rows[swaps];
      rows[swaps] = first;
      return true;
    }
    const auto all = simd::Load<simd::Vec<uint64_t, kFewRows>>(keys);
    uint32_t earlier = 0;
    uint32_t ties = 0;
    std::array<uint8_t, kFewRows> places;
    for (size_t i = 0; i < n; ++i) {
      const uint32_t tied = simd::MoveMask(all == keys[i]) & earlier;
      const uint32_t less = simd::MoveMask(all < keys[i]) & ((1U << n) - 1);
      places[i] = static_cast<uint8_t>(std::popcount(less | tied));
      ties |= tied;
      earlier |= 1U << i;
    }
    if (ties != 0 && ties_are_open) {
      return false;
    }
    std::array<Row, kFewRows> unsorted;
    std::copy_n(rows, n, unsorted.data());
    for (size_t i = 0; i < n; ++i) {
      rows[places[i]] = unsorted[i];
    }
    return true;
  }

  template<typename Position>
  bool Sort(size_t begin, size_t end, Position* order, SortBuffers& buffers,
            StopCheck check_stop = kNeverStops) {
    const size_t n = end - begin;
    if constexpr (kReadsTexts) {
      if (_plan) {
        const auto sorted = SortItems(begin, n, buffers.items, check_stop);
        bool in_order = true;
        for (size_t i = 0; i < n; ++i) {
          const size_t position = sorted[i].row - begin;
          order[i] = static_cast<Position>(position);
          in_order &= position == i;
        }
        return in_order;
      }
    }
    if (n > 1 && n <= kFewRows) {
      std::iota(order, order + n, Position{0});
      if (SortFew(begin, n, order)) {
        return false;
      }
    }
    if (IsInOrder(begin, end, _sources)) {
      std::iota(order, order + n, Position{0});
      return true;
    }
    const auto position_bits = static_cast<uint32_t>(std::bit_width(n - 1));
    const uint64_t positions = (uint64_t{1} << position_bits) - 1;
    const auto sorted =
      SortEntries(begin, n, position_bits, buffers.entries, check_stop);
    for (size_t i = 0; i < n; ++i) {
      order[i] = static_cast<Position>(sorted[i] & positions);
    }
    return false;
  }

 private:
  static constexpr size_t kFewRows = 8;
  static constexpr size_t kRowsAhead = 512;
  static constexpr bool kReadsTexts =
    requires(const Values& values, const Source& source) {
      values.Text(source, uint64_t{0});
    };

  const KeyBits& BitsBeside(uint32_t position_bits) {
    std::optional<KeyBits>& bits = _bits[position_bits];
    if (!bits) {
      bits.emplace(_ranges, 64 - position_bits);
    }
    return *bits;
  }

  IRS_NO_INLINE void FillAhead(size_t begin, size_t n);

  bool IsInOrder(size_t begin, size_t end,
                 std::span<const Source> sources) const {
    if (sources.empty() || end - begin < 2) {
      return true;
    }
    const auto next = sources.subspan(1);
    bool in_order = true;
    _values.With(sources.front(), [&](auto word_at) {
      size_t tied = begin;
      uint64_t tied_word = word_at(begin);
      for (size_t row = begin + 1; in_order && row < end; ++row) {
        const uint64_t word = word_at(row);
        if (word == tied_word) {
          continue;
        }
        in_order =
          tied_word < word && (row - tied == 1 || IsInOrder(tied, row, next));
        tied = row;
        tied_word = word;
      }
      in_order = in_order && IsInOrder(tied, end, next);
    });
    return in_order;
  }

  std::span<const WordRow> SortItems(size_t begin, size_t n,
                                     SortBuffer<WordRow>& buffer,
                                     StopCheck check_stop) const;
  std::span<const uint64_t> SortEntries(size_t begin, size_t n,
                                        uint32_t position_bits,
                                        SortBuffer<uint64_t>& buffer,
                                        StopCheck check_stop);

  Values _values;
  std::optional<KeyPlan<Values>> _plan;
  std::vector<Source> _sources;
  std::vector<WordRange> _ranges;
  std::array<std::optional<KeyBits>, 64> _bits;

  const size_t _rows;
  uint32_t _key_bits = 0;
  size_t _ahead_begin = 0;
  size_t _ahead_end = 0;
  std::array<uint64_t, kRowsAhead + kFewRows> _ahead;
};

template<typename Values>
KeySorter<Values>::KeySorter(Values values,
                             std::span<const KeyPart<Source>> parts,
                             size_t rows)
  : _values{std::move(values)}, _rows{rows} {
  const bool has_text =
    absl::c_any_of(parts, [](const auto& part) { return part.is_text; });
  if constexpr (kReadsTexts) {
    if (has_text) {
      _plan.emplace(_values, parts);
      return;
    }
  }
  SDB_ASSERT(!has_text);
  _sources.reserve(parts.size());
  _ranges.reserve(parts.size());
  for (const KeyPart<Source>& part : parts) {
    _sources.push_back(part.source);
    _ranges.push_back(part.range);
    _key_bits += part.range.Bits();
  }
}

template<typename Values>
void KeySorter<Values>::FillAhead(size_t begin, size_t n) {
  constexpr size_t kGrowth = 8;
  const bool follows = _ahead_begin <= begin && begin <= _ahead_end;
  const size_t most =
    std::min(kGrowth * (_ahead_end - _ahead_begin), kRowsAhead);
  const size_t count = std::min(std::max(n, follows ? most : 0), _rows - begin);
  PositionKeys<Values>{_values, _sources, BitsBeside(0), begin, 0}.FillKeys(
    _ahead.data(), count);
  std::fill_n(_ahead.data() + count, kFewRows, 0);
  _ahead_begin = begin;
  _ahead_end = begin + count;
}

template<typename Values>
std::span<const WordRow> KeySorter<Values>::SortItems(
  size_t begin, size_t n, SortBuffer<WordRow>& buffer,
  StopCheck check_stop) const {
  WordRow* const items = buffer.Start(n);
  for (size_t i = 0; i < n; ++i) {
    items[i].row = begin + i;
  }
  return _plan->Sort(buffer, n, check_stop);
}

template<typename Values>
std::span<const uint64_t> KeySorter<Values>::SortEntries(
  size_t begin, size_t n, uint32_t position_bits, SortBuffer<uint64_t>& buffer,
  StopCheck check_stop) {
  const PositionKeys<Values> keys{_values, _sources, BitsBeside(position_bits),
                                  begin, position_bits};
  keys.Fill(buffer.Start(n), n);
  return buffer.Sort(n, keys, check_stop);
}

}  // namespace irs::ordering
