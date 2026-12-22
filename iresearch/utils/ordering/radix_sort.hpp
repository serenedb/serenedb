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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/merge_ranges.hpp"
#include "iresearch/utils/ordering/merge_two.hpp"
#include "iresearch/utils/ordering/moves.hpp"
#include "iresearch/utils/ordering/natural_order.hpp"
#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/radix_sorter.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs::ordering {

template<typename T, typename Keys>
T* RadixSort(T* items, T* spare, size_t n, Keys keys, size_t depth = 0) {
  auto less = keys.LessFrom(depth);
  if (n <= tuning::kComparedItems<T>) {
    detail::SmallSort(items, n, less);
    return items;
  }
  OrderFinder order{
    n, [&](size_t lhs, size_t rhs) { return less(items[lhs], items[rhs]); },
    !keys.LastForAll(depth)         ? tuning::kRadixWideOrder
    : sizeof(T) <= sizeof(uint64_t) ? tuning::kPositionOrder
                                    : tuning::kRadixOrder};
  if (!order.Find()) {
    return RadixSorter<T, Keys>{keys}.Sort(items, spare, n, depth);
  }
  return SortFoundOrder(
    order, items, spare, n, less,
    [&](T* rest, T* scratch, size_t size) {
      RadixSorter<T, Keys>{keys}.SortInPlace(rest, scratch, size, depth);
      keys.Load(rest, size, depth);
    },
    [&](std::span<const SortedRange<T>> ranges, T* to) {
      MergeRanges(ranges, to, keys, depth);
    });
}

template<typename T>
class SortBuffer {
 public:
  T* Start(size_t most) { return RoomFor(_items, 2 * most); }
  size_t Bytes() const { return _items.capacity() * sizeof(T); }

  template<typename Keys>
  std::span<T> Sort(size_t n, Keys keys) {
    T* const items = _items.data();
    keys.Load(items, n, 0);
    return {RadixSort(items, items + n, n, keys), n};
  }

 private:
  ScratchVector<T> _items;
};

template<typename T, typename Keys>
void RadixSortInPlace(std::span<T> items, Keys keys, size_t depth = 0) {
  const size_t n = items.size();
  if (n <= tuning::kComparedItems<T>) {
    auto less = keys.LessFrom(depth);
    detail::SmallSort(items.data(), n, less);
    return;
  }
  const auto spare = std::make_unique_for_overwrite<T[]>(n);
  const T* const sorted = RadixSort(items.data(), spare.get(), n, keys, depth);
  if (sorted != items.data()) {
    detail::CopyItems(items.data(), sorted, n);
  }
}

}  // namespace irs::ordering
