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

#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/containers/bitset.hpp"

namespace irs {

class BitTree {
 public:
  explicit BitTree(size_t size) {
    _levels.emplace_back(size);
    while (_levels.back().words() > 1) {
      _levels.emplace_back(_levels.back().words());
    }
  }

  explicit BitTree(DynamicBitset bits) {
    _levels.push_back(std::move(bits));
    while (_levels.back().words() > 1) {
      const auto& below = _levels.back();
      DynamicBitset level{below.words()};
      for (size_t word = 0; word < below.words(); ++word) {
        level.reset(word, below[word] != 0);
      }
      _levels.push_back(std::move(level));
    }
  }

  size_t Size() const noexcept { return _levels.front().size(); }

  size_t Count() const noexcept { return _levels.front().count(); }

  bool Test(size_t at) const noexcept { return _levels.front().test(at); }

  uint64_t* Words() noexcept { return _levels.front().data(); }
  const uint64_t* Words() const noexcept { return _levels.front().data(); }

  void Set(size_t at) noexcept {
    const size_t word = DynamicBitset::word(at);
    const bool is_known = _levels.front()[word] != 0;
    _levels.front().set(at);
    if (!is_known) {
      SetAbove(word);
    }
  }

  void SetAbove(size_t word) noexcept {
    for (size_t level = 1; level < _levels.size(); ++level) {
      const size_t above = DynamicBitset::word(word);
      const bool is_known = _levels[level][above] != 0;
      _levels[level].set(word);
      if (is_known) {
        return;
      }
      word = above;
    }
  }

  void Clear() noexcept {
    for (size_t level = 1; level < _levels.size(); ++level) {
      const auto& used = _levels[level];
      for (size_t word = 0; word < used.words(); ++word) {
        ForEachSetBit(used[word], [&](uint32_t bit) IRS_FORCE_INLINE {
          const size_t at = DynamicBitset::bit_offset(word) + bit;
          _levels[level - 1].clear(at, at + 1);
        });
      }
    }
    _levels.back().clear();
  }

  void Merge(const BitTree& other) noexcept {
    SDB_ASSERT(Size() == other.Size());
    for (size_t level = 0; level < _levels.size(); ++level) {
      _levels[level].UnionWords(other._levels[level], 0,
                                _levels[level].words());
    }
  }

  size_t Next(size_t at) const noexcept {
    size_t level = 0;
    for (;; ++level) {
      if (level == _levels.size() || at >= _levels[level].size()) {
        return Size();
      }
      const size_t word = DynamicBitset::word(at);
      if (const auto rest = _levels[level][word] >> DynamicBitset::bit(at)) {
        at += std::countr_zero(rest);
        break;
      }
      at = word + 1;
    }
    for (; level != 0; --level) {
      at = DynamicBitset::bit_offset(at) +
           std::countr_zero(_levels[level - 1][at]);
    }
    return at;
  }

  size_t Last() const noexcept {
    size_t at = 0;
    for (size_t level = _levels.size(); level != 0; --level) {
      SDB_ASSERT(_levels[level - 1][at] != 0);
      at = DynamicBitset::bit_offset(at) +
           std::bit_width(_levels[level - 1][at]) - 1;
    }
    return at;
  }

  size_t Collect(size_t& at, size_t end,
                 std::span<uint32_t> values) const noexcept {
    SDB_ASSERT(end <= Size());
    const auto& bits = _levels.front();
    size_t count = 0;
    while (count < values.size() && (at = Next(at)) < end) {
      const size_t word = DynamicBitset::word(at);
      const size_t first = DynamicBitset::bit_offset(word);
      auto rest = bits[word] & HeadMask(DynamicBitset::bit(at));
      if (end - first < BitsRequired<uint64_t>()) {
        rest &= TailMask(static_cast<uint32_t>(end - first));
      }
      const size_t room = values.size() - count;
      if (static_cast<size_t>(std::popcount(rest)) > room) {
        rest &= (uint64_t{1} << SelectInWord(rest, room)) - 1;
      }
      ForEachSetBit(rest, [&](uint32_t bit) IRS_FORCE_INLINE {
        values[count++] = static_cast<uint32_t>(first + bit);
      });
      at = first + std::bit_width(rest);
    }
    return count;
  }

 private:
  std::vector<DynamicBitset> _levels;
};

}  // namespace irs
