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

namespace irs::ordering {

template<typename Values>
class PositionKeys : public InlineKeys {
 public:
  using Source = typename Values::Source;

  static constexpr bool kOrdersTiedWords = true;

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
    fill(fields.front(), [](size_t i) { return i; });
    for (const KeyBits::Field& field : fields.subspan(1)) {
      fill(field, [&](size_t i) { return entries[i]; });
    }
  }

  uint64_t Word(uint64_t entry, size_t) const {
    return entry >> _position_bits;
  }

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
      return keys.LessBelow(lhs, rhs, depth);
    };
  }

 private:
  bool LessBelow(uint64_t lhs, uint64_t rhs, size_t depth) const {
    while (++depth != _bits->Levels()) {
      Load(&lhs, 1, depth);
      Load(&rhs, 1, depth);
      if ((lhs ^ rhs) >> _position_bits != 0) {
        break;
      }
    }
    return lhs < rhs;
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

  KeySorter(Values values, std::span<const KeyPart<Source>> parts);

  template<typename Position>
  bool Sort(size_t begin, size_t end, Position* order, SortBuffers& buffers) {
    const size_t n = end - begin;
    if constexpr (kReadsTexts) {
      if (_plan) {
        const auto sorted = SortItems(begin, n, buffers.items);
        bool in_order = true;
        for (size_t i = 0; i < n; ++i) {
          const size_t position = sorted[i].row - begin;
          order[i] = static_cast<Position>(position);
          in_order &= position == i;
        }
        return in_order;
      }
    }
    if (IsInOrder(begin, end, _sources)) {
      std::iota(order, order + n, Position{0});
      return true;
    }
    const auto position_bits = static_cast<uint32_t>(std::bit_width(n - 1));
    const uint64_t positions = (uint64_t{1} << position_bits) - 1;
    const auto sorted = SortEntries(begin, n, position_bits, buffers.entries);
    for (size_t i = 0; i < n; ++i) {
      order[i] = static_cast<Position>(sorted[i] & positions);
    }
    return false;
  }

 private:
  static constexpr bool kReadsTexts =
    requires(const Values& values, const Source& source) {
      values.Text(source, uint64_t{0});
    };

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
                                     SortBuffer<WordRow>& buffer) const;
  std::span<const uint64_t> SortEntries(size_t begin, size_t n,
                                        uint32_t position_bits,
                                        SortBuffer<uint64_t>& buffer);

  Values _values;
  std::optional<KeyPlan<Values>> _plan;
  std::vector<Source> _sources;
  std::vector<WordRange> _ranges;
  std::array<std::optional<KeyBits>, 64> _bits;
};

template<typename Values>
KeySorter<Values>::KeySorter(Values values,
                             std::span<const KeyPart<Source>> parts)
  : _values{std::move(values)} {
  if constexpr (kReadsTexts) {
    if (std::ranges::any_of(parts, &KeyPart<Source>::is_text)) {
      _plan.emplace(_values, parts);
      return;
    }
  }
  SDB_ASSERT(std::ranges::none_of(parts, &KeyPart<Source>::is_text));
  _sources.reserve(parts.size());
  _ranges.reserve(parts.size());
  for (const KeyPart<Source>& part : parts) {
    _sources.push_back(part.source);
    _ranges.push_back(part.range);
  }
}

template<typename Values>
std::span<const WordRow> KeySorter<Values>::SortItems(
  size_t begin, size_t n, SortBuffer<WordRow>& buffer) const {
  WordRow* const items = buffer.Start(n);
  for (size_t i = 0; i < n; ++i) {
    items[i].row = begin + i;
  }
  const auto keys = _plan->SortKeys();
  keys.Load(items, n, 0);
  return buffer.Sort(n, keys);
}

template<typename Values>
std::span<const uint64_t> KeySorter<Values>::SortEntries(
  size_t begin, size_t n, uint32_t position_bits,
  SortBuffer<uint64_t>& buffer) {
  std::optional<KeyBits>& bits = _bits[position_bits];
  if (!bits) {
    bits.emplace(_ranges, 64 - position_bits);
  }
  const PositionKeys<Values> keys{_values, _sources, *bits, begin,
                                  position_bits};
  keys.Fill(buffer.Start(n), n);
  return buffer.Sort(n, keys);
}

}  // namespace irs::ordering
