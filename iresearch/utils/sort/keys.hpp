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

#include <compare>
#include <cstddef>
#include <cstdint>

#include "iresearch/utils/compiler.hpp"

namespace irs::ordering {

struct WordRow {
  uint64_t word;
  uint64_t row;
};

template<size_t Words>
struct InlineWords {
  uint64_t words[Words];

  bool operator==(const InlineWords&) const = default;
  auto operator<=>(const InlineWords&) const = default;

  IRS_FORCE_INLINE bool operator<(const InlineWords& other) const {
    unsigned long long borrow = 0;
    for (size_t i = Words; i-- > 0;) {
      __builtin_subcll(words[i], other.words[i], borrow, &borrow);
    }
    return borrow != 0;
  }
};

struct InlineKeys {
  static constexpr bool kOrdersTiedWords = false;
  static constexpr bool kLoadsWords = false;

  template<typename T>
  void Load(T*, size_t, size_t) const {}

  template<typename T>
  size_t Next(const T&, size_t depth) const {
    return depth + 1;
  }

  template<typename T>
  size_t SkipShared(T*, size_t, size_t depth) const {
    return depth + 1;
  }
};

template<typename Keys>
bool TiedWordsAreEqual(const Keys& keys, size_t depth) {
  return keys.LastForAll(depth) && !Keys::kOrdersTiedWords;
}

struct OneWordKeys : InlineKeys {
  template<typename T>
  bool Last(const T&, size_t) const {
    return true;
  }

  bool LastForAll(size_t) const { return true; }
};

template<typename WordOf>
struct OneWord : OneWordKeys {
  [[no_unique_address]] WordOf word_of;

  constexpr explicit OneWord(WordOf word) : word_of{word} {}

  template<typename T>
  auto Word(const T& item, size_t) const {
    return word_of(item);
  }

  auto LessFrom(size_t) const {
    return [word = word_of](const auto& lhs, const auto& rhs) {
      return word(lhs) < word(rhs);
    };
  }
};

inline constexpr OneWord kByWord{[](const WordRow& row) { return row.word; }};

template<typename WordOf>
struct TwoWords : InlineKeys {
  [[no_unique_address]] WordOf word_of;

  explicit TwoWords(WordOf word) : word_of{word} {}

  template<typename T>
  uint64_t Word(const T& item, size_t depth) const {
    return word_of(item, depth);
  }

  template<typename T>
  bool Last(const T&, size_t depth) const {
    return LastForAll(depth);
  }

  bool LastForAll(size_t depth) const { return depth == 1; }

  auto LessFrom(size_t) const {
    return [word = word_of](const auto& lhs, const auto& rhs) {
      const auto whole = [&](const auto& item) {
        return static_cast<unsigned __int128>(word(item, 0)) << 64 |
               word(item, 1);
      };
      bool is_less = whole(lhs) < whole(rhs);
      asm("" : "+r"(is_less));
      return is_less;
    };
  }
};

template<typename Rows>
class CachedWord {
 public:
  static constexpr bool kOrdersTiedWords = false;
  static constexpr bool kLoadsWords = true;

  explicit CachedWord(Rows rows) : _rows{rows} {}

  uint64_t Word(const WordRow& item, size_t) const { return item.word; }

  bool WordLess(const WordRow& lhs, const WordRow& rhs) const {
    return lhs.word < rhs.word;
  }

  void SetWords(WordRow* items, size_t n, const WordRow& from) const {
    for (size_t i = 0; i < n; ++i) {
      items[i].word = from.word;
    }
  }

  void Load(WordRow* items, size_t n, size_t depth) const {
    _rows.Load(items, n, depth);
  }

  WordRow ItemOf(uint64_t row) const {
    WordRow item{0, row};
    Load(&item, 1, 0);
    return item;
  }

  bool ReadsTextAfter(size_t depth) const {
    return _rows.ReadsTextAfter(depth);
  }

  void Prefetch(const WordRow* items, size_t n, size_t depth) const {
    _rows.Prefetch(items, n, depth);
  }

  size_t Next(const WordRow& item, size_t depth) const {
    return _rows.Next(item, depth);
  }

  size_t SharedDepth(const WordRow* items, size_t n, size_t depth) const {
    return _rows.SharedDepth(items, n, depth);
  }

  size_t SkipShared(WordRow* items, size_t n, size_t depth) const {
    const size_t next = SharedDepth(items, n, Next(items[0], depth));
    Load(items, n, next);
    return next;
  }

  bool Last(const WordRow& item, size_t depth) const {
    return _rows.Last(item, depth);
  }

  bool LastForAll(size_t depth) const { return _rows.LastForAll(depth); }

  auto LessFrom(size_t depth) const {
    return [rows = _rows, depth, last = TiedWordsAreEqual(*this, depth)](
             const WordRow& lhs, const WordRow& rhs) {
      return last || lhs.word != rhs.word ? lhs.word < rhs.word
                                          : rows.Less(lhs, rhs, depth);
    };
  }

 private:
  [[no_unique_address]] Rows _rows;
};

}  // namespace irs::ordering
