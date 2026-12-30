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

#include <absl/base/optimization.h>
#include <absl/functional/function_ref.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <span>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/sort/quick_sort.hpp"

namespace irs::ordering {

using StopCheck = absl::FunctionRef<void()>;

inline constexpr auto kNeverStops = [] {};

template<typename T, typename Keys>
class RadixSorter {
 public:
  explicit RadixSorter(Keys keys, StopCheck check_stop = kNeverStops)
    : _keys{keys}, _check_stop{check_stop} {}

  T* Sort(T* items, std::span<T> spare, size_t n) {
    _spare_size = spare.size();
    return SortRange(items, spare.data(), n, nullptr, 0, kMostLevels);
  }

  void SortFew(T* items, size_t n) {
    SDB_ASSERT(n <= detail::kSmallSort);
    if (n > 1) {
      SortRange(items, items, n, items, 0, kMostLevels);
    }
  }

 private:
  using Word = decltype(std::declval<const Keys&>().Word(
    std::declval<const T&>(), size_t{0}));

  static constexpr uint32_t kDigitBits = 11;
  static constexpr size_t kBuckets = size_t{1} << kDigitBits;
  static constexpr uint32_t kSplitBits = 8;
  static constexpr size_t kUnsplitItems = size_t{1} << 19;
  static constexpr uint32_t kMostLevels = 32;

  using Ends = std::array<size_t, size_t{1} << kSplitBits>;

  struct Digit {
    uint32_t shift;
    uint32_t bits;

    size_t Buckets() const { return size_t{1} << bits; }

    size_t operator()(Word word) const {
      return static_cast<size_t>(word >> shift) & (Buckets() - 1);
    }
  };

  struct Bits {
    uint32_t top;
    uint32_t width;

    explicit Bits(Word varying)
      : top{static_cast<uint32_t>(std::bit_width(varying))},
        width{top - static_cast<uint32_t>(std::countr_zero(varying))} {}
  };

  static T* Deliver(T* sorted, T* wanted, size_t n) {
    if (!wanted || wanted == sorted) {
      return sorted;
    }
    std::copy_n(sorted, n, wanted);
    return wanted;
  }

  T* SortRange(T* items, T* spare, size_t n, T* wanted, size_t depth,
               uint32_t levels) {
    const bool is_small = n <= detail::kSmallSort;
    if (levels == 0 || (is_small && !Keys::kLoadsWords)) {
      detail::SortByComparing(items, n, _keys.LessFrom(depth));
      return Deliver(items, wanted, n);
    }
    const Word varying = Varying(items, n, depth);
    if (varying == 0) {
      return SortTied(items, spare, n, wanted, depth, levels);
    }
    if constexpr (Keys::kLoadsWords) {
      if (is_small) {
        SortByWord(items, n, depth, levels);
        return Deliver(items, wanted, n);
      }
    }
    const Bits bits{varying};
    if (n > _spare_size) {
      SortBucketsInPlace(items, spare, n, depth, bits, levels);
      return Deliver(items, wanted, n);
    }
    if (n > kUnsplitItems && bits.width > 2 * kDigitBits) {
      return SortBuckets(items, spare, n, wanted ? wanted : spare, depth, bits,
                         levels);
    }
    return Deliver(SortDigits(items, spare, n, depth, bits, levels), wanted, n);
  }

  T* SortTied(T* items, T* spare, size_t n, T* wanted, size_t depth,
              uint32_t levels) {
    const T tied = items[0];
    if (_keys.Last(tied, depth)) {
      return Deliver(items, wanted, n);
    }
    const size_t next = _keys.SkipShared(items, n, depth);
    T* const sorted = SortRange(items, spare, n, wanted, next, levels);
    KeepFirstWords(sorted, n, tied, depth);
    return sorted;
  }

  void SortByWord(T* items, size_t n, size_t depth, uint32_t levels) {
    detail::SmallSort(items, n, [&](const T& lhs, const T& rhs) {
      return _keys.WordLess(lhs, rhs);
    });
    if (!_keys.LastForAll(depth)) {
      SortGroups(items, items, n, depth, 0, false, levels);
    }
  }

  void KeepFirstWords(T* items, size_t n, const T& tied, size_t depth) const {
    if constexpr (requires { _keys.SetWords(items, n, tied); }) {
      if (depth == 0) {
        _keys.SetWords(items, n, tied);
      }
    }
  }

  Word Varying(const T* items, size_t n, size_t depth) const {
    const Word first = _keys.Word(items[0], depth);
    Word varying = 0;
    for (size_t i = 1; i < n; ++i) {
      varying |= _keys.Word(items[i], depth) ^ first;
    }
    return varying;
  }

  T* SortDigits(T* items, T* spare, size_t n, size_t depth, Bits varying,
                uint32_t levels) {
    const auto size = static_cast<uint32_t>(std::bit_width(n));
    uint32_t covered = varying.width;
    if (covered <= std::min(size, kDigitBits)) {
      const Digit digit{varying.top - covered, covered};
      CountDigits(items, n, depth, digit);
      Pass(items, spare, n, depth, digit, 0);
    } else {
      const uint32_t leaves_few_ties = (2 * size + 4) / 3;
      const uint32_t half = (covered + 1) / 2;
      const bool settles_all =
        _keys.LastForAll(depth) && half < size && covered <= 2 * kDigitBits;
      const uint32_t bits =
        std::min({kDigitBits, settles_all ? half : leaves_few_ties, half});
      covered = std::min(covered, 2 * bits);
      const Digit low{varying.top - covered, bits};
      const Digit high{low.shift + bits, bits};
      CountDigits(items, n, depth, low, high);
      Pass(items, spare, n, depth, low, 0);
      Pass(items, spare, n, depth, high, kBuckets);
    }
    if (covered < varying.width || !_keys.LastForAll(depth)) {
      SortGroups(items, spare, n, depth, varying.top - covered,
                 covered < varying.width, levels);
    }
    return items;
  }

  template<typename... Digits>
  void CountDigits(const T* items, size_t n, size_t depth, Digits... digits) {
    uint32_t* counts = _counts.data();
    ((std::fill_n(counts, digits.Buckets(), 0), counts += kBuckets), ...);
    for (size_t i = 0; i < n; ++i) {
      const Word word = _keys.Word(items[i], depth);
      counts = _counts.data();
      ((++counts[digits(word)], counts += kBuckets), ...);
    }
  }

  void Pass(T*& items, T*& spare, size_t n, size_t depth, Digit digit,
            size_t counted) {
    uint32_t* const starts = _counts.data() + counted;
    if (starts[digit(_keys.Word(items[0], depth))] == n) {
      return;
    }
    Scatter(items, spare, n, depth, digit, starts);
    std::swap(items, spare);
  }

  template<typename Count>
  void Scatter(const T* from, T* to, size_t n, size_t depth, Digit digit,
               Count* counts) const {
    Count sum = 0;
    for (size_t bucket = 0; bucket < digit.Buckets(); ++bucket) {
      sum += std::exchange(counts[bucket], sum);
    }
    for (size_t i = 0; i < n; ++i) {
      to[counts[digit(_keys.Word(from[i], depth))]++] = from[i];
    }
  }

  T* SortBuckets(T* items, T* spare, size_t n, T* wanted, size_t depth,
                 Bits varying, uint32_t levels) {
    const uint32_t bits = std::min(varying.width, kSplitBits);
    const Digit digit{varying.top - bits, bits};
    Ends ends{};
    for (size_t i = 0; i < n; ++i) {
      ++ends[digit(_keys.Word(items[i], depth))];
    }
    Scatter(items, spare, n, depth, digit, ends.data());
    VisitBuckets(std::span{ends}.first(digit.Buckets()),
                 [&](size_t begin, size_t size) {
                   SortGroup(spare + begin, items + begin, size, wanted + begin,
                             depth, bits < varying.width, levels);
                 });
    return wanted;
  }

  void SortBucketsInPlace(T* items, T* spare, size_t n, size_t depth,
                          Bits varying, uint32_t levels) {
    constexpr size_t kAhead = 2 * ABSL_CACHELINE_SIZE / sizeof(T);
    const uint32_t bits = std::min(varying.width, kSplitBits);
    const Digit digit{varying.top - bits, bits};
    const auto bucket_of = [&](const T& item) {
      return digit(_keys.Word(item, depth));
    };
    Ends ends{};
    for (size_t i = 0; i < n; ++i) {
      ++ends[bucket_of(items[i])];
    }
    Ends next;
    std::exclusive_scan(ends.begin(), ends.end(), next.begin(), size_t{0});
    std::partial_sum(ends.begin(), ends.end(), ends.begin());
    for (size_t bucket = 0; bucket < digit.Buckets(); ++bucket) {
      while (next[bucket] != ends[bucket]) {
        T item = items[next[bucket]];
        for (size_t home = bucket_of(item); home != bucket;
             home = bucket_of(item)) {
          T* const place = items + next[home]++;
          __builtin_prefetch(place + kAhead, 1);
          std::swap(item, *place);
        }
        items[next[bucket]++] = item;
      }
    }
    VisitBuckets(std::span{ends}.first(digit.Buckets()),
                 [&](size_t begin, size_t size) {
                   SortGroup(items + begin, spare, size, items + begin, depth,
                             bits < varying.width, levels);
                 });
  }

  template<typename Visit>
  void VisitBuckets(std::span<const size_t> ends, Visit visit) const {
    size_t begin = 0;
    for (const size_t end : ends) {
      if (begin != end) {
        _check_stop();
        visit(begin, end - begin);
      }
      begin = end;
    }
  }

  void SortGroups(T* items, T* spare, size_t n, size_t depth, uint32_t shift,
                  bool same_word, uint32_t levels) {
    if constexpr (requires { _keys.Prefetch(items, n, depth); }) {
      if (!same_word && _keys.ReadsTextAfter(depth)) {
        VisitGroups(items, n, depth, shift, [&](size_t begin, size_t size) {
          if (!_keys.Last(items[begin], depth)) {
            _keys.Prefetch(items + begin, size,
                           _keys.Next(items[begin], depth));
          }
        });
      }
    }
    VisitGroups(items, n, depth, shift, [&](size_t begin, size_t size) {
      SortGroup(items + begin, spare + begin, size, items + begin, depth,
                same_word, levels);
    });
  }

  template<typename Visit>
  void VisitGroups(const T* items, size_t n, size_t depth, uint32_t shift,
                   Visit visit) const {
    size_t begin = 0;
    Word group = _keys.Word(items[0], depth) >> shift;
    for (size_t i = 1; i <= n; ++i) {
      const Word next = i == n ? ~group : _keys.Word(items[i], depth) >> shift;
      if (next != group) {
        if (i - begin > 1) {
          visit(begin, i - begin);
        }
        begin = i;
        group = next;
      }
    }
  }

  void SortGroup(T* items, T* spare, size_t n, T* wanted, size_t depth,
                 bool same_word, uint32_t levels) {
    if (same_word) {
      SortRange(items, spare, n, wanted, depth, levels - 1);
      return;
    }
    const T tied = items[0];
    if (n == 1 || _keys.Last(tied, depth)) {
      Deliver(items, wanted, n);
      return;
    }
    const size_t next = _keys.Next(tied, depth);
    _keys.Load(items, n, next);
    SortRange(items, spare, n, wanted, next, levels - 1);
    KeepFirstWords(wanted, n, tied, depth);
  }

  [[no_unique_address]] Keys _keys;
  const StopCheck _check_stop;
  size_t _spare_size = 0;
  std::array<uint32_t, 2 * kBuckets> _counts;
};

template<typename T, typename Keys>
void SortFew(T* items, size_t n, Keys keys) {
  if constexpr (Keys::kLoadsWords) {
    RadixSorter<T, Keys>{keys}.SortFew(items, n);
  } else {
    detail::SmallSort(items, n, keys.LessFrom(0));
  }
}

}  // namespace irs::ordering
