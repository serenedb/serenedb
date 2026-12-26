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
#include <cstdint>
#include <iterator>
#include <span>

#include "iresearch/utils/ordering/merge_ranges.hpp"
#include "iresearch/utils/ordering/merge_two.hpp"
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
bool AreStretchesLong(std::span<const T> items, const Pieces<T>& pieces,
                      Less less) {
  constexpr size_t kSampled = 6;
  constexpr size_t kMostShort = 1;
  constexpr size_t kNear = 2;
  size_t are_short = 0;
  for (size_t i = 0; i != kSampled && are_short <= kMostShort; ++i) {
    const T* const item =
      items.data() + (2 * i + 1) * items.size() / (2 * kSampled);
    const auto& piece = *std::prev(absl::c_partition_point(
      pieces, [&](std::span<const T> other) { return other.data() <= item; }));
    const auto at = static_cast<size_t>(item - piece.data());
    if (at < kNear || at + kNear > piece.size()) {
      ++are_short;
      continue;
    }
    const T& before = piece[at - kNear];
    const T& behind = piece[at + kNear - 1];
    are_short += absl::c_any_of(pieces, [&](std::span<const T> other) {
      const auto next = absl::c_partition_point(
        other, [&](const T& each) { return !less(before, each); });
      return other.data() != piece.data() && next != other.end() &&
             less(*next, behind);
    });
  }
  return are_short <= kMostShort;
}

template<typename T, typename Less>
T* MergeFewPieces(std::span<T> items, std::span<T> spare, Pieces<T>& pieces,
                  Less less) {
  while (true) {
    size_t at = 0;
    for (size_t i = 1; i + 1 < pieces.size(); ++i) {
      if (pieces[i].size() + pieces[i + 1].size() <
          pieces[at].size() + pieces[at + 1].size()) {
        at = i;
      }
    }
    const std::span<T> lhs = pieces[at];
    const std::span<T> rhs = pieces[at + 1];
    const std::span<T> both{lhs.data(), lhs.size() + rhs.size()};
    if (both.size() > spare.size()) {
      MergeNeighbours(both, lhs.size(), spare, less);
    } else {
      MergeTwo<T>(lhs, rhs, spare.data(), less);
      if (pieces.size() == 2) {
        return spare.data();
      }
      std::copy_n(spare.data(), both.size(), both.data());
    }
    if (pieces.size() == 2) {
      return items.data();
    }
    pieces[at] = both;
    pieces.erase(pieces.begin() + at + 1);
  }
}

template<typename T>
bool SetAsideForMerge(std::span<T> items, std::span<T> spare,
                      Pieces<T>& pieces) {
  auto& largest = *absl::c_max_element(
    pieces,
    [](const auto& lhs, const auto& rhs) { return lhs.size() < rhs.size(); });
  const size_t rest = items.size() - largest.size();
  if (rest > spare.size()) {
    return false;
  }
  T* to = spare.data();
  for (auto& piece : pieces) {
    if (&piece != &largest) {
      std::copy_n(piece.data(), piece.size(), to);
      piece = {to, piece.size()};
      to += piece.size();
    }
  }
  std::copy_backward(largest.begin(), largest.end(), items.end());
  largest = items.subspan(rest);
  return true;
}

}  // namespace detail

template<typename T, typename Keys>
T* JoinOrderedPieces(T* items, std::span<T> spare, size_t n, Keys keys) {
  constexpr size_t kItemsPerPiece = 64;
  constexpr size_t kPiecesInPlace = 64;
  constexpr size_t kFewItems = 1024;
  constexpr size_t kMostPieces = 8;
  constexpr size_t kSmallBytes = size_t{1} << 20;
  const size_t few_pieces =
    sizeof(T) <= sizeof(uint64_t) || n * sizeof(T) > kSmallBytes ? 4 : 2;
  constexpr size_t kFewPiecesInPlace =
    sizeof(T) <= sizeof(uint64_t) ? kMostPieces : kMostPieces / 2;
  const bool has_room = n <= spare.size();
  const bool merges_in_place = !has_room && spare.size() >= kLeastMergeRoom;
  const auto less = keys.LessFrom(0);
  const auto tied = [&](const T& lhs, const T& rhs) {
    if constexpr (Keys::kOrdersTiedWords) {
      return keys.Tied(lhs, rhs);
    } else {
      return !less(lhs, rhs);
    }
  };
  const size_t items_per_piece = n <= kFewItems ? n
                                 : has_room     ? kItemsPerPiece
                                                : n / kPiecesInPlace + 1;
  auto pieces =
    detail::OrderedPieces(std::span{items, n}, items_per_piece, less, tied);
  if (pieces.size() < 2) {
    return pieces.empty() ? nullptr : items;
  }
  if (has_room ? pieces.size() <= few_pieces
               : merges_in_place && pieces.size() <= kFewPiecesInPlace) {
    return detail::MergeFewPieces(std::span{items, n}, spare, pieces, less);
  }
  if (!detail::AreStretchesLong(std::span<const T>{items, n}, pieces, less)) {
    return nullptr;
  }
  if (merges_in_place && pieces.size() <= kMostPieces) {
    return detail::MergeFewPieces(std::span{items, n}, spare, pieces, less);
  }
  UnstableSort(std::span{pieces}, [&](std::span<T> lhs, std::span<T> rhs) {
    return less(lhs.front(), rhs.front()) ||
           (!less(rhs.front(), lhs.front()) && less(lhs.back(), rhs.back()));
  });
  if (!has_room &&
      !detail::SetAsideForMerge(std::span{items, n}, spare, pieces)) {
    return nullptr;
  }
  T* const to = has_room ? spare.data() : items;
  MergeRanges(std::span<const std::span<T>>{pieces}, to, keys);
  return to;
}

}  // namespace irs::ordering
