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
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <span>

#include "iresearch/utils/ordering/merge_ranges.hpp"
#include "iresearch/utils/ordering/unstable_sort.hpp"

namespace irs::ordering {
namespace detail {

inline constexpr size_t kLeastPieces = 4;

template<typename T>
using Pieces = absl::InlinedVector<std::span<T>, kLeastPieces>;

template<typename T, typename Less, typename Tied>
size_t TurnFallingPiece(std::span<T> items, size_t begin, size_t end, Less less,
                        Tied tied) {
  size_t group = begin;
  for (; end != items.size(); ++end) {
    if (less(items[end], items[end - 1])) {
      std::reverse(items.begin() + group, items.begin() + end);
      group = end;
    } else if (!tied(items[end - 1], items[end])) {
      break;
    }
  }
  std::reverse(items.begin() + group, items.begin() + end);
  std::reverse(items.begin() + begin, items.begin() + end);
  return end;
}

template<typename T, typename Less, typename Tied>
Pieces<T> OrderedPieces(std::span<T> items, size_t items_per_piece, Less less,
                        Tied tied) {
  constexpr size_t kPiecesAhead = 16;
  const size_t n = items.size();
  const size_t least = kLeastPieces + n / (kPiecesAhead * items_per_piece);
  Pieces<T> pieces;
  for (size_t begin = 0; begin != n;) {
    if (pieces.size() >= least + begin / items_per_piece) {
      return {};
    }
    size_t end = begin + 1;
    while (end != n && !less(items[end], items[end - 1])) {
      ++end;
    }
    if (end != n && tied(items[begin], items[end - 1])) {
      end = TurnFallingPiece(items, begin, end, less, tied);
    }
    pieces.push_back(items.subspan(begin, end - begin));
    begin = end;
  }
  return pieces;
}

template<typename T, typename Less>
size_t OverlappingItems(const Pieces<T>& pieces, Less less) {
  size_t overlapping = 0;
  for (size_t i = 1; i < pieces.size(); ++i) {
    const auto& before = pieces[i - 1];
    overlapping +=
      before.end() - absl::c_lower_bound(before, pieces[i].front(), less);
  }
  return overlapping;
}

template<typename T>
std::unique_ptr<T[]> SetAsideForMerge(std::span<T> items, std::span<T> spare,
                                      Pieces<T>& pieces) {
  auto& largest = *absl::c_max_element(
    pieces,
    [](const auto& lhs, const auto& rhs) { return lhs.size() < rhs.size(); });
  const size_t rest = items.size() - largest.size();
  std::unique_ptr<T[]> room;
  if (rest > spare.size()) {
    room = std::make_unique_for_overwrite<T[]>(rest);
  }
  T* to = room ? room.get() : spare.data();
  for (auto& piece : pieces) {
    if (&piece != &largest) {
      std::copy_n(piece.data(), piece.size(), to);
      piece = {to, piece.size()};
      to += piece.size();
    }
  }
  std::copy_backward(largest.begin(), largest.end(), items.end());
  largest = items.subspan(rest);
  return room;
}

}  // namespace detail

template<typename T, typename Keys>
T* JoinOrderedPieces(T* items, std::span<T> spare, size_t n, Keys keys) {
  constexpr size_t kItemsPerPiece = 64;
  constexpr size_t kPiecesInPlace = 64;
  constexpr size_t kFewItems = 1024;
  const bool has_room = n <= spare.size();
  const auto less = keys.LessFrom(0);
  const auto tied = [&](const T& lhs, const T& rhs) {
    if constexpr (Keys::kOrdersTiedWords) {
      return keys.Tied(lhs, rhs);
    } else {
      return !less(lhs, rhs);
    }
  };
  auto pieces = detail::OrderedPieces(
    std::span{items, n}, has_room ? kItemsPerPiece : n / kPiecesInPlace + 1,
    less, tied);
  if (pieces.size() < 2) {
    return pieces.empty() ? nullptr : items;
  }
  UnstableSort(std::span{pieces}, [&](std::span<T> lhs, std::span<T> rhs) {
    return less(lhs.front(), rhs.front()) ||
           (!less(rhs.front(), lhs.front()) && less(lhs.back(), rhs.back()));
  });
  if (n <= kFewItems && detail::OverlappingItems(pieces, less) > n / 4) {
    return nullptr;
  }
  const auto room =
    has_room ? nullptr
             : detail::SetAsideForMerge(std::span{items, n}, spare, pieces);
  T* const to = has_room ? spare.data() : items;
  MergeRanges(std::span<const std::span<T>>{pieces}, to, keys);
  return to;
}

}  // namespace irs::ordering
