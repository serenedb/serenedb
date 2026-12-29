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
#include <limits>
#include <span>

#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/natural_order.hpp"
#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/radix_sorter.hpp"

namespace irs::ordering {

inline constexpr size_t kMostSpareItems = size_t{1} << 20;
inline constexpr size_t kSpareForAll = std::numeric_limits<size_t>::max();

template<typename T, typename Keys>
T* RadixSort(T* items, std::span<T> spare, size_t n, Keys keys,
             StopCheck check_stop = kNeverStops) {
  if (n <= detail::kSmallSort) {
    SortFew(items, n, keys);
    return items;
  }
  if (T* const joined = JoinOrderedPieces(items, spare, n, keys)) {
    return joined;
  }
  return RadixSorter<T, Keys>{keys, check_stop}.Sort(items, spare, n);
}

template<typename T, size_t MostSpare = kMostSpareItems>
class SortBuffer {
 public:
  SortBuffer() = default;
  explicit SortBuffer(const duckdb::Allocator& allocator) : _items(allocator) {}

  static constexpr size_t SpareBytes(size_t most) {
    return SpareItems(most) * sizeof(T);
  }
  static constexpr size_t BytesFor(size_t most) {
    return most * sizeof(T) + SpareBytes(most);
  }

  T* Start(size_t most) { return RoomFor(_items, most + SpareItems(most)); }
  T* Items() { return _items.data(); }
  size_t Bytes() const { return _items.capacity() * sizeof(T); }

  template<typename Keys>
  std::span<T> Sort(size_t n, Keys keys, StopCheck check_stop = kNeverStops) {
    const std::span items{_items};
    return {RadixSort(items.data(), items.subspan(n), n, keys, check_stop), n};
  }

 private:
  static constexpr size_t SpareItems(size_t most) {
    return std::min(most, MostSpare);
  }

  ScratchVector<T> _items;
};

template<typename T, typename Keys>
void RadixSortInPlace(std::span<T> items, Keys keys) {
  const size_t n = items.size();
  if (n <= detail::kSmallSort) {
    SortFew(items.data(), n, keys);
    return;
  }
  const size_t spare_size = std::min(n, kMostSpareItems);
  ScratchVector<T> spare(spare_size);
  const T* const sorted = RadixSort(items.data(), std::span{spare}, n, keys);
  if (sorted != items.data()) {
    std::copy_n(sorted, n, items.data());
  }
}

}  // namespace irs::ordering
