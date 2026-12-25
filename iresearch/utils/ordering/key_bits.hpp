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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

namespace irs::ordering {

struct WordRange {
  uint64_t least = ~uint64_t{0};
  uint64_t most = 0;
  uint64_t varying = 0;

  template<typename Word>
  static WordRange Of(const Word* words, size_t n) {
    Word least = std::numeric_limits<Word>::max();
    Word most = 0;
    Word varying = 0;
    for (size_t i = 0; i < n; ++i) {
      least = std::min(least, words[i]);
      most = std::max(most, words[i]);
      varying |= words[i] ^ words[0];
    }
    return {least, most, varying};
  }

  bool operator==(const WordRange&) const = default;

  bool Empty() const { return least > most; }
  uint32_t Bits() const {
    return Empty() || varying == 0
             ? 0
             : static_cast<uint32_t>(std::bit_width(most - least) -
                                     std::countr_zero(varying));
  }

  void Add(const WordRange& other) {
    if (other.Empty()) {
      return;
    }
    if (!Empty()) {
      varying |= least ^ other.least;
    }
    varying |= other.varying;
    least = std::min(least, other.least);
    most = std::max(most, other.most);
  }
};

class KeyBits {
 public:
  struct Field {
    uint64_t least = 0;
    uint64_t mask = 0;
    uint32_t word = 0;
    uint32_t right = 0;
    uint32_t left = 0;

    uint64_t Of(uint64_t value) const {
      return ((value - least) >> right & mask) << left;
    }

    uint64_t ValueIn(uint64_t packed) const {
      return least + ((packed >> left & mask) << right);
    }
  };

  KeyBits() = default;

  KeyBits(std::span<const WordRange> ranges, uint32_t room) {
    _levels.push_back(0);
    uint32_t left = room;
    const auto start_level = [&] {
      _levels.push_back(_fields.size());
      left = room;
    };
    for (size_t word = 0; word < ranges.size(); ++word) {
      const WordRange& range = ranges[word];
      if (range.Empty() || range.varying == 0) {
        continue;
      }
      if (left == 0) {
        start_level();
      }
      const auto low = static_cast<uint32_t>(std::countr_zero(range.varying));
      auto high =
        static_cast<uint32_t>(std::bit_width(range.most - range.least));
      uint64_t least = range.least;
      if (high - low > left) {
        const uint32_t right = high - left;
        high += ((range.most >> right) - (least >> right)) >> left != 0;
        least &= ~uint64_t{0} << (high - left);
      }
      while (true) {
        const uint32_t taken = std::min(high - low, left);
        high -= taken;
        left -= taken;
        _fields.push_back({least, ~uint64_t{0} >> (64 - taken),
                           static_cast<uint32_t>(word), high, left});
        if (high == low) {
          break;
        }
        start_level();
      }
    }
    _levels.push_back(_fields.size());
  }

  size_t Levels() const { return _levels.size() - 1; }

  std::span<const Field> Level(size_t level) const {
    return {_fields.data() + _levels[level],
            _levels[level + 1] - _levels[level]};
  }

 private:
  std::vector<Field> _fields;
  std::vector<size_t> _levels;
};

}  // namespace irs::ordering
