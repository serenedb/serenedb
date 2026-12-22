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
#include <functional>
#include <memory>
#include <span>
#include <type_traits>

#include "iresearch/utils/ordering/merge_ranges.hpp"
#include "iresearch/utils/ordering/moves.hpp"
#include "iresearch/utils/ordering/natural_order.hpp"
#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs::ordering {

template<typename T, typename Less = std::less<>>
void UnstableSort(std::span<T> sorted, Less less = {}) {
  static_assert(std::is_trivially_copyable_v<T>);
  T* const items = sorted.data();
  const size_t n = sorted.size();
  if (n < 2) {
    return;
  }
  OrderFinder order{
    n, [&](size_t lhs, size_t rhs) { return less(items[lhs], items[rhs]); },
    tuning::kComparedOrder};
  if (n <= detail::kInsertionOnly || !order.Find()) {
    detail::SortByComparing(items, n, less);
    return;
  }
  if (order.InPlace()) {
    detail::TurnForwards(items, order.Pieces());
    return;
  }
  const auto spare = std::make_unique_for_overwrite<T[]>(n);
  T* const placed = SortFoundOrder(
    order, items, spare.get(), n, less,
    [&](T* rest, T*, size_t size) {
      detail::SortByComparing(rest, size, less);
    },
    [&](std::span<const SortedRange<T>> ranges, T* to) {
      MergeRanges(ranges, to, ComparedKeys<Less>{less}, 0);
    });
  if (placed != items) {
    detail::CopyItems(items, placed, n);
  }
}

}  // namespace irs::ordering
