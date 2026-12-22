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

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/key_bits.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

namespace irs::ordering {

using WordColumns = std::span<const uint64_t* const>;

class PositionKeys : public InlineKeys {
 public:
  static constexpr bool kOrdersTiedWords = true;

  PositionKeys(const KeyBits& bits, WordColumns words, uint32_t position_bits)
    : _bits{&bits}, _words{words.data()}, _position_bits{position_bits} {}

  size_t Position(uint64_t entry) const {
    return entry & ((uint64_t{1} << _position_bits) - 1);
  }

  uint64_t Entry(size_t position, size_t depth) const {
    return _bits->Packed(_words, position, depth) << _position_bits | position;
  }

  void Fill(uint64_t* entries, size_t n) const {
    const auto fields = _bits->Level(0);
    SDB_ASSERT(!fields.empty());
    const auto fill = [&](KeyBits::Field field, auto start) {
      field.left += _position_bits;
      const uint64_t* const words = _words[field.word];
      for (size_t i = 0; i < n; ++i) {
        entries[i] = start(i) | field.Of(words[i]);
      }
    };
    fill(fields.front(), [](size_t i) { return i; });
    for (const KeyBits::Field& field : fields.subspan(1)) {
      fill(field, [entries](size_t i) { return entries[i]; });
    }
  }

  uint64_t Word(uint64_t entry, size_t) const {
    return entry >> _position_bits;
  }

  bool LastForAll(size_t depth) const { return depth + 1 == _bits->Levels(); }
  bool Last(uint64_t, size_t depth) const { return LastForAll(depth); }

  void Load(uint64_t* entries, size_t n, size_t depth) const {
    for (size_t i = 0; i < n; ++i) {
      entries[i] = Entry(Position(entries[i]), depth);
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
      const uint64_t left = Entry(Position(lhs), depth);
      const uint64_t right = Entry(Position(rhs), depth);
      if ((left ^ right) >> _position_bits != 0) {
        return left < right;
      }
    }
    return lhs < rhs;
  }

  const KeyBits* _bits;
  const uint64_t* const* _words;
  uint32_t _position_bits;
};

class PositionSorter {
 public:
  PositionSorter(WordColumns words, std::span<const WordRange> ranges)
    : _words{words.begin(), words.end()},
      _ranges{ranges.begin(), ranges.end()},
      _shifted(words.size()) {}

  template<typename Position>
  bool Sort(size_t begin, size_t end, Position* order,
            SortBuffer<uint64_t>& buffer) {
    const size_t n = end - begin;
    for (size_t i = 0; i < _words.size(); ++i) {
      _shifted[i] = _words[i] + begin;
    }
    if (IsInOrder(n)) {
      std::iota(order, order + n, Position{0});
      return true;
    }
    const auto position_bits = static_cast<uint32_t>(std::bit_width(n - 1));
    std::optional<KeyBits>& bits = _bits[position_bits];
    if (!bits) {
      bits.emplace(_ranges, 64 - position_bits);
    }
    const PositionKeys keys{*bits, WordColumns{_shifted}, position_bits};
    keys.Fill(buffer.Start(n), n);
    const auto sorted = buffer.Sort(n, keys);
    for (size_t i = 0; i < n; ++i) {
      order[i] = static_cast<Position>(keys.Position(sorted[i]));
    }
    return false;
  }

 private:
  bool IsInOrder(size_t n) const {
    for (size_t row = 1; row < n; ++row) {
      for (const uint64_t* const words : _shifted) {
        if (words[row] != words[row - 1]) {
          if (words[row] < words[row - 1]) {
            return false;
          }
          break;
        }
      }
    }
    return true;
  }

  std::vector<const uint64_t*> _words;
  std::vector<WordRange> _ranges;
  std::vector<const uint64_t*> _shifted;
  std::array<std::optional<KeyBits>, 64> _bits;
};

}  // namespace irs::ordering
