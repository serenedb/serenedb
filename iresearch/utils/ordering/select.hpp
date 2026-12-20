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
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <utility>

#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs::ordering {
namespace detail {

struct SampleRank {
  size_t size;
  double rank;
  double spread;
};

inline SampleRank SampleFor(size_t n, size_t nth) {
  const auto bits = static_cast<uint32_t>(std::bit_width(n));
  const size_t size = size_t{1} << (2 * bits / 3 - 1);
  return {size,
          static_cast<double>(nth) * static_cast<double>(size) /
            static_cast<double>(n),
          std::sqrt(static_cast<double>(bits * size / 6))};
}

template<typename T, typename Less>
size_t SampledPivot(T* items, size_t n, size_t nth, uint32_t limit, Less& less);

template<typename T, typename Less>
void SelectLoop(T* items, size_t n, size_t nth, uint32_t limit, Less& less) {
  const T* ancestor = nullptr;
  while (n > kSmallSort) {
    if (limit == 0) {
      std::make_heap(items, items + n, less);
      std::sort_heap(items, items + n, less);
      return;
    }
    const bool central = nth > n / 4 && nth < n - n / 4;
    const size_t sampled =
      central ? tuning::kSampledCentral : tuning::kSampledSelect;
    const size_t pivot = n > sampled ? SampledPivot(items, n, nth, limit, less)
                                     : ChoosePivot(items, n, less);
    if (ancestor && !less(*ancestor, items[pivot])) {
      auto not_above = [&](const T& lhs, const T& rhs) {
        return !less(rhs, lhs);
      };
      const size_t equal = SplitAt(items, n, pivot, not_above) + 1;
      if (nth < equal) {
        return;
      }
      items += equal;
      n -= equal;
      nth -= equal;
      ancestor = nullptr;
      continue;
    }
    const size_t below = SplitAt(items, n, pivot, less);
    if (below == nth) {
      return;
    }
    const size_t before = n;
    if (nth < below) {
      n = below;
    } else {
      ancestor = items + below;
      items += below + 1;
      n -= below + 1;
      nth -= below + 1;
    }
    limit -= n > before - before / 8;
  }
  SmallSort(items, n, less);
}

template<typename T, typename Less>
size_t SampledPivot(T* items, size_t n, size_t nth, uint32_t limit,
                    Less& less) {
  const SampleRank sample = SampleFor(n, nth);
  const size_t step = n / sample.size;
  for (size_t i = 0; i < sample.size; ++i) {
    std::swap(items[i], items[i * step + step / 2]);
  }
  const double wanted =
    sample.rank + (nth < n / 2 ? sample.spread : -sample.spread);
  const auto pivot = static_cast<size_t>(
    std::clamp(wanted, 0.0, static_cast<double>(sample.size - 1)));
  SelectLoop(items, sample.size, pivot, limit, less);
  return pivot;
}

}  // namespace detail

template<typename T, typename Less>
void Select(T* items, size_t n, size_t nth, Less less) {
  constexpr uint32_t kBadSplits = 8;
  if (n < 2 || nth >= n || detail::FinishIfOrdered(items, n, less)) {
    return;
  }
  detail::SelectLoop(items, n, nth, kBadSplits, less);
}

template<typename Keys>
void SelectRows(WordRow* items, size_t n, size_t nth, const Keys& keys,
                size_t depth = 0, uint32_t levels = 32) {
  if (levels == 0) {
    Select(items, n, nth, keys.LessFrom(depth));
    return;
  }
  Select(items, n, nth, [](const WordRow& lhs, const WordRow& rhs) {
    return lhs.word < rhs.word;
  });
  const uint64_t word = items[nth].word;
  if (keys.Last(items[nth], depth)) {
    return;
  }
  WordRow* const begin = std::partition(
    items, items + nth, [&](const WordRow& item) { return item.word != word; });
  WordRow* const end =
    std::partition(items + nth, items + n,
                   [&](const WordRow& item) { return item.word == word; });
  const auto size = static_cast<size_t>(end - begin);
  if (size == 1) {
    return;
  }
  const size_t next = keys.SkipShared(begin, size, depth);
  SelectRows(begin, size, items + nth - begin, keys, next, levels - 1);
  for (size_t i = 0; i < size; ++i) {
    begin[i].word = word;
  }
}

}  // namespace irs::ordering
