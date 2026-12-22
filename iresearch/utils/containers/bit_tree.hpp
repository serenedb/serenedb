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
#include <utility>
#include <vector>

#include "iresearch/utils/containers/bitset.hpp"

namespace irs {

class BitTree {
 public:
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

  void Set(size_t at) noexcept {
    for (auto& level : _levels) {
      const size_t word = DynamicBitset::word(at);
      const bool is_known = level[word] != 0;
      level.set(at);
      if (is_known) {
        return;
      }
      at = word;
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

 private:
  std::vector<DynamicBitset> _levels;
};

}  // namespace irs
