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
#include <span>
#include <vector>

namespace irs::ordering {

struct WordRange {
  uint64_t least = ~uint64_t{0};
  uint64_t most = 0;
  uint64_t varying = 0;

  static WordRange Of(const uint64_t* words, size_t n) {
    WordRange range;
    for (size_t i = 0; i < n; ++i) {
      range.least = std::min(range.least, words[i]);
      range.most = std::max(range.most, words[i]);
      range.varying |= words[i] ^ words[0];
    }
    return range;
  }

  bool Empty() const { return least > most; }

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
    uint64_t least;
    uint64_t mask;
    uint32_t word;
    uint32_t right;
    uint32_t left;

    uint64_t Of(uint64_t value) const {
      return ((value - least) >> right & mask) << left;
    }
  };

  KeyBits() = default;

  KeyBits(std::span<const WordRange> ranges, uint32_t room) {
    _levels.push_back(0);
    uint32_t left = room;
    for (size_t word = 0; word < ranges.size(); ++word) {
      const WordRange& range = ranges[word];
      if (range.Empty() || range.varying == 0) {
        continue;
      }
      const auto low = static_cast<uint32_t>(std::countr_zero(range.varying));
      auto width = static_cast<uint32_t>(
        std::bit_width((range.most - range.least) >> low));
      _bits += width;
      while (width != 0) {
        if (left == 0) {
          _levels.push_back(_fields.size());
          left = room;
        }
        const uint32_t taken = std::min(width, left);
        width -= taken;
        left -= taken;
        _fields.push_back({range.least, ~uint64_t{0} >> (64 - taken),
                           static_cast<uint32_t>(word), low + width, left});
      }
    }
    _levels.push_back(_fields.size());
  }

  uint32_t Bits() const { return _bits; }
  size_t Levels() const { return _levels.size() - 1; }

  uint64_t Packed(const uint64_t* const* words, size_t row,
                  size_t level) const {
    uint64_t packed = 0;
    for (const Field& field : Level(level)) {
      packed |= field.Of(words[field.word][row]);
    }
    return packed;
  }

  std::span<const Field> Level(size_t level) const {
    return {_fields.data() + _levels[level],
            _levels[level + 1] - _levels[level]};
  }

 private:
  std::vector<Field> _fields;
  std::vector<size_t> _levels;
  uint32_t _bits = 0;
};

}  // namespace irs::ordering
