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

#include <absl/algorithm/container.h>

#include <cstddef>
#include <functional>
#include <span>
#include <type_traits>

#include "iresearch/utils/ordering/quick_sort.hpp"

namespace irs::ordering {
namespace detail {

template<typename T, typename Less>
bool MostlyFalls(std::span<const T> items, const Less& less) {
  constexpr size_t kPairs = 64;
  constexpr size_t kFewestFalls = 4;
  constexpr size_t kFallsPerRise = 8;
  if (items.size() < 8 * kPairs) {
    return false;
  }
  const size_t step = (items.size() - 1) / kPairs;
  size_t falls = 0;
  size_t rises = 0;
  for (size_t at = 0; at != kPairs * step; at += step) {
    falls += less(items[at + step], items[at]);
    rises += less(items[at], items[at + step]);
  }
  return falls >= kFewestFalls && falls >= kFallsPerRise * rises;
}

}  // namespace detail

template<typename T, typename Less = std::less<>>
void UnstableSort(std::span<T> items, Less less = {}) {
  static_assert(std::is_trivially_copyable_v<T>);
  if (detail::FinishIfOrdered(items.data(), items.size(), less)) {
    return;
  }
  if (detail::MostlyFalls(std::span<const T>{items}, less)) {
    absl::c_reverse(items);
  }
  detail::SortByComparing(items.data(), items.size(), less);
}

}  // namespace irs::ordering
