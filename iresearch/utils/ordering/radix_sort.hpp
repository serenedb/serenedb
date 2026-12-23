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
#include <cstddef>
#include <memory>
#include <span>

#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/natural_order.hpp"
#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/radix_sorter.hpp"

namespace irs::ordering {

template<typename T, typename Keys>
T* RadixSort(T* items, T* spare, size_t n, Keys keys) {
  if (n <= detail::kSmallSort) {
    detail::SmallSort(items, n, keys.LessFrom(0));
    return items;
  }
  if (T* const joined = JoinOrderedPieces(items, spare, n, keys)) {
    return joined;
  }
  return RadixSorter<T, Keys>{keys}.Sort(items, spare, n);
}

template<typename T>
class SortBuffer {
 public:
  T* Start(size_t most) { return RoomFor(_items, 2 * most); }
  T* Items() { return _items.data(); }
  size_t Bytes() const { return _items.capacity() * sizeof(T); }

  template<typename Keys>
  std::span<T> Sort(size_t n, Keys keys) {
    T* const items = _items.data();
    return {RadixSort(items, items + n, n, keys), n};
  }

 private:
  ScratchVector<T> _items;
};

template<typename T, typename Keys>
void RadixSortInPlace(std::span<T> items, Keys keys) {
  const size_t n = items.size();
  if (n <= detail::kSmallSort) {
    detail::SmallSort(items.data(), n, keys.LessFrom(0));
    return;
  }
  const auto spare = std::make_unique_for_overwrite<T[]>(n);
  const T* const sorted = RadixSort(items.data(), spare.get(), n, keys);
  if (sorted != items.data()) {
    std::copy_n(sorted, n, items.data());
  }
}

}  // namespace irs::ordering
