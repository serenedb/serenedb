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
#include <span>
#include <utility>

#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

namespace irs::ordering {
namespace detail {

inline constexpr size_t kSampledItems = 1000;

template<typename T>
inline constexpr size_t kSortedAtOnce = kNetworked<T> ? kSmallSort : 16;

struct PivotSample {
  size_t size;
  size_t pivot;
};

template<typename T>
PivotSample GatherSample(T* items, size_t n, size_t nth) {
  const auto bits = static_cast<uint32_t>(std::bit_width(n));
  const size_t size = size_t{1} << (2 * bits / 3 - 1);
  const size_t step = n / size;
  for (size_t i = 0; i < size; ++i) {
    std::swap(items[i], items[i * step + step / 2]);
  }
  const double share = static_cast<double>(nth) / static_cast<double>(n);
  const double spread = std::sqrt(static_cast<double>(bits * size / 6));
  const double wanted =
    share * static_cast<double>(size) + (nth < n / 2 ? spread : -spread);
  return {size, static_cast<size_t>(
                  std::clamp(wanted, 0.0, static_cast<double>(size - 1)))};
}

template<typename T, typename Less>
void SelectLoop(T* items, size_t n, size_t nth, uint32_t limit,
                const Less& less) {
  const T* ancestor = nullptr;
  while (n > kSortedAtOnce<T>) {
    if (limit == 0) {
      T* const end = items + nth + 1;
      std::make_heap(items, end, less);
      for (T* item = end; item != items + n; ++item) {
        if (less(*item, *items)) {
          std::pop_heap(items, end, less);
          std::swap(*item, end[-1]);
          std::push_heap(items, end, less);
        }
      }
      std::pop_heap(items, end, less);
      return;
    }
    size_t pivot;
    if (n > kSampledItems) {
      const PivotSample sample = GatherSample(items, n, nth);
      SelectLoop(items, sample.size, sample.pivot, limit, less);
      pivot = sample.pivot;
    } else {
      pivot = ChoosePivot(items, n, less);
    }
    if (ancestor && !less(*ancestor, items[pivot])) {
      const auto not_above = [&](const T& lhs, const T& rhs) {
        return !less(rhs, lhs);
      };
      const size_t equal = SplitAt(items, n, pivot, not_above).below + 1;
      if (nth < equal) {
        return;
      }
      items += equal;
      n -= equal;
      nth -= equal;
      ancestor = nullptr;
      continue;
    }
    const size_t below = SplitAt(items, n, pivot, less).below;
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
void SelectRows(WordRow* items, size_t n, size_t nth, const Keys& keys) {
  constexpr uint32_t kMostLevels = 32;
  std::span<WordRow> rows{items, n};
  std::span<WordRow> tied;
  uint64_t tied_word = 0;
  size_t depth = 0;
  for (uint32_t level = 0;; ++level) {
    if (level == kMostLevels) {
      Select(rows.data(), rows.size(), nth, keys.LessFrom(depth));
      break;
    }
    Select(rows.data(), rows.size(), nth,
           [](const WordRow& lhs, const WordRow& rhs) {
             return lhs.word < rhs.word;
           });
    const WordRow row = rows[nth];
    if (keys.Last(row, depth)) {
      break;
    }
    const auto middle = rows.begin() + nth;
    const auto begin = std::partition(
      rows.begin(), middle,
      [&](const WordRow& item) { return item.word != row.word; });
    const auto end = std::partition(
      middle, rows.end(),
      [&](const WordRow& item) { return item.word == row.word; });
    if (end - begin == 1) {
      break;
    }
    rows = {begin, end};
    nth = middle - begin;
    if (level == 0) {
      tied = rows;
      tied_word = row.word;
    }
    depth = keys.SkipShared(rows.data(), rows.size(), depth);
  }
  for (WordRow& row : tied) {
    row.word = tied_word;
  }
}

template<typename Keys>
void SelectEach(WordRow* items, size_t n, std::span<const size_t> ranks,
                const Keys& keys, size_t before = 0) {
  if (ranks.empty()) {
    return;
  }
  const size_t middle = ranks.size() / 2;
  const size_t nth = ranks[middle] - before;
  SelectRows(items, n, nth, keys);
  SelectEach(items, nth, ranks.first(middle), keys, before);
  SelectEach(items + nth + 1, n - nth - 1, ranks.subspan(middle + 1), keys,
             before + nth + 1);
}

}  // namespace irs::ordering
