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

#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <cstddef>
#include <span>

#include "iresearch/utils/ordering/merge_ranges.hpp"
#include "iresearch/utils/ordering/unstable_sort.hpp"

namespace irs::ordering {
namespace detail {

inline constexpr size_t kLeastPieces = 4;

template<typename T, typename Less>
absl::InlinedVector<std::span<T>, kLeastPieces> OrderedPieces(
  std::span<T> items, Less less) {
  constexpr size_t kItemsPerPiece = 64;
  const size_t n = items.size();
  absl::InlinedVector<std::span<T>, kLeastPieces> pieces;
  for (size_t begin = 0; begin != n;) {
    if (pieces.size() == kLeastPieces + begin / kItemsPerPiece) {
      return {};
    }
    size_t end = begin + 1;
    while (end != n && !less(items[end], items[end - 1])) {
      ++end;
    }
    if (end == begin + 1) {
      while (end != n && less(items[end], items[end - 1])) {
        ++end;
      }
      std::reverse(items.begin() + begin, items.begin() + end);
    }
    pieces.push_back(items.subspan(begin, end - begin));
    begin = end;
  }
  return pieces;
}

}  // namespace detail

template<typename T, typename Keys>
T* JoinOrderedPieces(T* items, T* spare, size_t n, Keys keys) {
  const auto less = keys.LessFrom(0);
  auto pieces = detail::OrderedPieces(std::span{items, n}, less);
  if (pieces.size() < 2) {
    return pieces.empty() ? nullptr : items;
  }
  UnstableSort(std::span{pieces}, [&](std::span<T> lhs, std::span<T> rhs) {
    return less(lhs.front(), rhs.front()) ||
           (!less(rhs.front(), lhs.front()) && less(lhs.back(), rhs.back()));
  });
  MergeRanges(std::span<const std::span<T>>{pieces}, spare, keys);
  return spare;
}

}  // namespace irs::ordering
