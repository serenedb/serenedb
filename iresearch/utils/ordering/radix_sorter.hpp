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
#include <utility>

#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/digits.hpp"
#include "iresearch/utils/ordering/moves.hpp"
#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/tuning.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::ordering {

template<typename T, typename Keys>
class RadixSorter {
 public:
  explicit RadixSorter(Keys keys) : _keys{keys} {}

  T* Sort(T* items, T* spare, size_t n, size_t depth = 0) {
    return SortRange(items, spare, n, nullptr, depth, kMaxLevels);
  }

  void SortInPlace(T* items, T* spare, size_t n, size_t depth = 0) {
    SortRange(items, spare, n, items, depth, kMaxLevels);
  }

 private:
  using Word = decltype(std::declval<const Keys&>().Word(
    std::declval<const T&>(), size_t{0}));

  static constexpr uint32_t kMaxPasses = 2;
  static constexpr uint32_t kMaxLevels = 32;

  struct Passes {
    uint32_t count;
    uint32_t bits;
  };

  struct Split {
    Word varying;
    uint32_t bits;
  };

  using SplitCounts = std::array<size_t, size_t{1} << tuning::kSplitBits>;

  static uint32_t Top(Word varying) {
    return static_cast<uint32_t>(std::bit_width(varying));
  }

  static uint32_t Width(Word varying) {
    return varying == 0
             ? 0
             : Top(varying) - static_cast<uint32_t>(std::countr_zero(varying));
  }

  static Passes PassesFor(size_t n, uint32_t width) {
    constexpr uint32_t kMostBits = tuning::kDigitBits;
    const auto size = static_cast<uint32_t>(std::bit_width(n));
    if (width <= std::min(size, kMostBits)) {
      return {1, width};
    }
    const uint32_t bits = std::min(kMostBits, (2 * size + 4) / 3);
    const uint32_t half = (width + 1) / 2;
    return {kMaxPasses, half <= std::min(bits + 1, kMostBits) ? half : bits};
  }

  static T* Deliver(T* sorted, T* wanted, size_t n) {
    if (!wanted || wanted == sorted) {
      return sorted;
    }
    detail::CopyItems(wanted, sorted, n);
    return wanted;
  }

  T* SortRange(T* items, T* spare, size_t n, T* wanted, size_t depth,
               uint32_t levels) {
    if (n <= tuning::kComparedItems<T> || levels == 0) {
      SortByComparing(items, n, depth);
      return Deliver(items, wanted, n);
    }
    if (n > tuning::kTwoPassItems) {
      return SortLarge(items, spare, n, wanted, depth, levels);
    }
    Word varying = Varying(items, n, depth);
    while (varying == 0 && !_keys.Last(items[0], depth)) {
      depth = _keys.SkipShared(items, n, depth);
      varying = Varying(items, n, depth);
    }
    if (const size_t closer = _keys.GoCloser(items, varying, n, depth);
        closer != depth) {
      depth = closer;
      varying = Varying(items, n, depth);
    }
    T* const sorted = varying == 0
                        ? items
                        : SortInCache(items, spare, n, depth, varying, levels);
    return Deliver(sorted, wanted, n);
  }

  void SortByComparing(T* items, size_t n, size_t depth) const {
    auto less = _keys.LessFrom(depth);
    if (n <= detail::kSmallSort) {
      detail::SmallSort(items, n, less);
    } else {
      detail::SortByComparing(items, n, less);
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

  T* SortInCache(T* items, T* spare, size_t n, size_t depth, Word varying,
                 uint32_t levels) {
    const uint32_t width = Width(varying);
    const Passes passes = PassesFor(n, width);
    const uint32_t covered = std::min(width, passes.count * passes.bits);
    const uint32_t shift = Top(varying) - covered;
    const detail::PowerDigits digits{shift, passes.bits};
    CountDigits(items, n, depth, digits, passes.count);
    T* sorted = nullptr;
    if (AnyCrowded(n, digits.Buckets(), passes.count)) {
      const detail::OddDigits odd{shift, covered, kMaxPasses};
      CountDigits(items, n, depth, odd, kMaxPasses);
      sorted = RunPasses(items, spare, n, depth, odd, kMaxPasses);
    } else {
      sorted = RunPasses(items, spare, n, depth, digits, passes.count);
    }
    if (covered < width || !_keys.LastForAll(depth)) {
      FixGroups(sorted, sorted == items ? spare : items, n, depth, shift,
                covered < width, levels);
    }
    return sorted;
  }

  template<typename Digits>
  T* RunPasses(T* items, T* spare, size_t n, size_t depth, const Digits& digits,
               uint32_t passes) {
    const size_t buckets = digits.Buckets();
    for (uint32_t pass = 0; pass < passes; ++pass) {
      uint32_t* const starts = _counts.data() + pass * buckets;
      uint32_t sum = 0;
      uint32_t most = 0;
      for (size_t bucket = 0; bucket < buckets; ++bucket) {
        most = std::max(most, starts[bucket]);
        sum += std::exchange(starts[bucket], sum);
      }
      if (most != n) {
        Scatter(items, spare, n, depth, digits.Pass(pass), starts);
        std::swap(items, spare);
      }
    }
    return items;
  }

  template<typename Count>
  static bool Crowded(const Count* counts, size_t buckets) {
    constexpr size_t kLine = 64;
    constexpr size_t kSets = 64;
    size_t filled = 0;
    for (size_t bucket = 0; bucket < buckets; ++bucket) {
      filled += counts[bucket] != 0;
    }
    if (filled > kSets * tuning::kCrowdedWays) {
      return false;
    }
    std::array<size_t, kSets> streams{};
    const size_t sampled = std::min(filled, kSets);
    size_t start = 0;
    for (size_t bucket = 0, seen = 0; seen < sampled; ++bucket) {
      if (counts[bucket] != 0) {
        ++streams[start * sizeof(T) / kLine % kSets];
        start += counts[bucket];
        ++seen;
      }
    }
    const size_t room = tuning::kCrowdedWays * sampled;
    size_t excess = 0;
    for (const size_t here : streams) {
      excess += std::max(here * filled, room) - room;
    }
    return 2 * excess > filled * sampled;
  }

  bool AnyCrowded(size_t n, size_t buckets, uint32_t passes) const {
    if (n * sizeof(T) < tuning::kCrowdedBytes) {
      return false;
    }
    for (uint32_t pass = 0; pass < passes; ++pass) {
      if (Crowded(_counts.data() + pass * buckets, buckets)) {
        return true;
      }
    }
    return false;
  }

  T* SortLarge(T* items, T* spare, size_t n, T* wanted, size_t depth,
               uint32_t levels) {
    SplitCounts ends;
    Split split = CountTopBits(items, n, depth, ends);
    while (split.varying == 0) {
      if (_keys.Last(items[0], depth)) {
        return Deliver(items, wanted, n);
      }
      depth = _keys.SkipShared(items, n, depth);
      split = CountTopBits(items, n, depth, ends);
    }
    if (const size_t closer = _keys.GoCloser(items, split.varying, n, depth);
        closer != depth) {
      depth = closer;
      split = CountTopBits(items, n, depth, ends);
    }
    const uint32_t top = Top(split.varying);
    const uint32_t width = Width(split.varying);
    const detail::PowerSplit power{top, split.bits};
    size_t buckets = power.Buckets();
    bool same_word = split.bits < width;
    if (top >= 2 * split.bits && Crowded(ends.data(), buckets)) {
      const detail::OddSplit odd{top, split.bits};
      buckets = odd.Buckets();
      same_word = true;
      CountSplit(items, n, depth, odd, ends);
      ScatterSplit(items, spare, n, depth, odd, ends);
    } else {
      ScatterSplit(items, spare, n, depth, power, ends);
    }
    if (!wanted) {
      wanted = spare;
    }
    size_t begin = 0;
    for (size_t bucket = 0; bucket < buckets; ++bucket) {
      const size_t size = ends[bucket] - begin;
      if (size != 0) {
        const bool in_room = wanted != items && size <= tuning::kTwoPassItems;
        SortGroup(spare + begin, in_room ? RoomFor(_room, size) : items + begin,
                  size, wanted + begin, depth, same_word, levels - 1);
      }
      begin = ends[bucket];
    }
    return wanted;
  }

  template<typename BucketOf>
  Word CountSplit(const T* items, size_t n, size_t depth, BucketOf bucket_of,
                  SplitCounts& counts) const {
    std::fill_n(counts.begin(), bucket_of.Buckets(), 0);
    const Word first = _keys.Word(items[0], depth);
    Word varying = 0;
    for (size_t i = 0; i < n; ++i) {
      const Word word = _keys.Word(items[i], depth);
      varying |= word ^ first;
      ++counts[bucket_of(word)];
    }
    return varying;
  }

  template<typename BucketOf>
  void ScatterSplit(const T* items, T* spare, size_t n, size_t depth,
                    BucketOf bucket_of, SplitCounts& ends) const {
    size_t sum = 0;
    for (size_t bucket = 0; bucket < bucket_of.Buckets(); ++bucket) {
      sum += std::exchange(ends[bucket], sum);
    }
    Scatter(items, spare, n, depth, bucket_of, ends.data());
  }

  Split CountTopBits(const T* items, size_t n, size_t depth,
                     SplitCounts& counts) const {
    constexpr size_t kSampled = 256;
    const auto wanted = static_cast<uint32_t>(
      std::bit_width(n * sizeof(T) / tuning::kBucketBytes));
    const Word first = _keys.Word(items[0], depth);
    Word guess = 1;
    for (size_t i = 0; i < n; i += n / kSampled) {
      guess |= _keys.Word(items[i], depth) ^ first;
    }
    while (true) {
      const uint32_t bits =
        std::min({Width(guess), tuning::kSplitBits, wanted});
      const Word varying = CountSplit(
        items, n, depth, detail::PowerSplit{Top(guess), bits}, counts);
      if (Top(varying) <= Top(guess)) {
        return {varying, bits};
      }
      guess |= varying;
    }
  }

  void SortGroup(T* items, T* spare, size_t n, T* wanted, size_t depth,
                 bool same_word, uint32_t levels) {
    if (!same_word) {
      if (n == 1 || _keys.Last(items[0], depth)) {
        Deliver(items, wanted, n);
        return;
      }
      depth = _keys.Next(items[0], depth);
      _keys.Load(items, n, depth);
    }
    SortRange(items, spare, n, wanted, depth, levels);
  }

  bool IsTied(const T* items, size_t n, size_t depth) const {
    if (_keys.LastForAll(depth) || n > tuning::kComparedItems<T>) {
      return false;
    }
    const Word first = _keys.Word(items[0], depth);
    bool tied = true;
    for (size_t i = 1; i < n; ++i) {
      tied &= _keys.Word(items[i], depth) == first;
    }
    return tied;
  }

  template<typename Visit>
  void ForEachGroup(const T* items, size_t n, size_t depth, uint32_t shift,
                    Visit visit) const {
    size_t begin = 0;
    Word group = _keys.Word(items[0], depth) >> shift;
    for (size_t i = 1; i < n; ++i) {
      const Word next = _keys.Word(items[i], depth) >> shift;
      if (next != group) {
        visit(begin, i);
        begin = i;
        group = next;
      }
    }
    visit(begin, n);
  }

  void FixGroups(T* items, T* spare, size_t n, size_t depth, uint32_t shift,
                 bool same_word, uint32_t levels) {
    if constexpr (requires { _keys.Prefetch(items, n, depth); }) {
      if (!same_word && !_keys.Last(items[0], depth) &&
          _keys.Prefetches(_keys.Next(items[0], depth))) {
        ForEachGroup(items, n, depth, shift, [&](size_t begin, size_t end) {
          if (end - begin > 1 && !_keys.Last(items[begin], depth)) {
            _keys.Prefetch(items + begin, end - begin,
                           _keys.Next(items[begin], depth));
          }
        });
      }
    }
    ForEachGroup(items, n, depth, shift, [&](size_t begin, size_t end) {
      const size_t size = end - begin;
      if (size <= 1) {
        return;
      }
      const bool split = same_word && !IsTied(items + begin, size, depth);
      if (split && size <= tuning::kComparedItems<T>) {
        SortByComparing(items + begin, size, depth);
      } else {
        SortGroup(items + begin, spare + begin, size, items + begin, depth,
                  split, levels - 1);
      }
    });
  }

  template<typename Digits>
  void CountDigits(const T* items, size_t n, size_t depth, const Digits& digits,
                   uint32_t passes) {
    const size_t buckets = digits.Buckets();
    std::fill_n(_counts.begin(), passes * buckets, 0);
    if (passes == 1) {
      CountPasses(items, n, depth, buckets, digits.Pass(0));
    } else {
      CountPasses(items, n, depth, buckets, digits.Pass(0), digits.Pass(1));
    }
  }

  template<typename... DigitOf>
  void CountPasses(const T* items, size_t n, size_t depth, size_t buckets,
                   DigitOf... digit_of) {
    for (size_t i = 0; i < n; ++i) {
      const Word word = _keys.Word(items[i], depth);
      uint32_t* counts = _counts.data();
      ((++counts[digit_of(word)], counts += buckets), ...);
    }
  }

  template<typename BucketOf, typename Offset>
  void Scatter(const T* from, T* to, size_t n, size_t depth, BucketOf bucket_of,
               Offset* starts) const {
    constexpr size_t kAtOnce = 4;
    size_t i = 0;
    for (; i + kAtOnce <= n; i += kAtOnce) {
      std::array<size_t, kAtOnce> buckets;
      for (size_t j = 0; j < kAtOnce; ++j) {
        size_t bucket = bucket_of(_keys.Word(from[i + j], depth));
        if constexpr (sizeof(T) <= sizeof(uint64_t)) {
          bucket = Opaque(bucket);
        }
        buckets[j] = bucket;
      }
      for (size_t j = 0; j < kAtOnce; ++j) {
        detail::CopyOne(to + starts[buckets[j]]++, from + i + j);
      }
    }
    for (; i < n; ++i) {
      detail::CopyOne(to + starts[bucket_of(_keys.Word(from[i], depth))]++,
                      from + i);
    }
  }

  static constexpr size_t kOddBuckets = 8;

  [[no_unique_address]] Keys _keys;
  ScratchVector<T> _room;
  alignas(
    64) std::array<uint32_t, kMaxPasses*((size_t{1} << tuning::kDigitBits) +
                                         kOddBuckets)> _counts;
};

}  // namespace irs::ordering
