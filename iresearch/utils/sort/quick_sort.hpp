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
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/sort/moves.hpp"

namespace irs::ordering {
namespace detail {

inline constexpr size_t kSmallSort = 32;
inline constexpr size_t kPivotRecursion = 64;
inline constexpr size_t kBlock = 64;

template<typename T, typename Less>
void InsertTail(T* begin, T* tail, const Less& less) {
  if (!less(*tail, *(tail - 1))) {
    return;
  }
  const T moved = *tail;
  T* gap = tail;
  do {
    CopyOne(gap, gap - 1);
    --gap;
  } while (gap != begin && less(moved, *(gap - 1)));
  CopyOne(gap, &moved);
}

template<typename T, typename Less>
void InsertionSort(T* items, size_t n, size_t sorted, const Less& less) {
  for (size_t i = sorted; i < n; ++i) {
    InsertTail(items, items + i, less);
  }
}

template<typename T, typename Less>
IRS_FORCE_INLINE void OrderPair(T* items, size_t a, size_t b,
                                const Less& less) {
  T* const left = items + a;
  T* const right = items + b;
  const bool swap = less(*right, *left);
  const T* const low = Pick(swap, right, left);
  const T* const high = Pick(swap, left, right);
  Scratch<T, 1> kept;
  CopyOne(kept.Data(), high);
  std::memmove(static_cast<void*>(left), static_cast<const void*>(low),
               sizeof(T));
  CopyOne(right, kept.Data());
}

template<typename T, typename Less, size_t N>
IRS_FORCE_INLINE void RunNetwork(T* items, const uint8_t (&pairs)[N][2],
                                 const Less& less) {
  [&]<size_t... I>(std::index_sequence<I...>) {
    (OrderPair(items, pairs[I][0], pairs[I][1], less), ...);
  }(std::make_index_sequence<N>{});
}

inline constexpr uint8_t kNetwork9[25][2] = {
  {0, 3}, {1, 7}, {2, 5}, {4, 8}, {0, 7}, {2, 4}, {3, 8}, {5, 6}, {0, 2},
  {1, 3}, {4, 5}, {7, 8}, {1, 4}, {3, 6}, {5, 7}, {0, 1}, {2, 4}, {3, 5},
  {6, 8}, {2, 3}, {4, 5}, {6, 7}, {1, 2}, {3, 4}, {5, 6},
};

inline constexpr uint8_t kNetwork13[45][2] = {
  {0, 12},  {1, 10}, {2, 9},  {3, 7},  {5, 11},  {6, 8}, {1, 6},   {2, 3},
  {4, 11},  {7, 9},  {8, 10}, {0, 4},  {1, 2},   {3, 6}, {7, 8},   {9, 10},
  {11, 12}, {4, 6},  {5, 9},  {8, 11}, {10, 12}, {0, 5}, {3, 8},   {4, 7},
  {6, 11},  {9, 10}, {0, 1},  {2, 5},  {6, 9},   {7, 8}, {10, 11}, {1, 3},
  {2, 4},   {5, 6},  {9, 10}, {1, 2},  {3, 4},   {5, 7}, {6, 8},   {2, 3},
  {4, 5},   {6, 7},  {8, 9},  {3, 4},  {5, 6},
};

template<typename T, typename Less>
IRS_FORCE_INLINE void Sort4Into(const T* from, T* to, const Less& less) {
  const bool c1 = less(from[1], from[0]);
  const bool c2 = less(from[3], from[2]);
  const T* const a = from + c1;
  const T* const b = from + !c1;
  const T* const c = from + 2 + c2;
  const T* const d = from + 2 + !c2;
  const bool c3 = less(*c, *a);
  const bool c4 = less(*d, *b);
  const T* const low = Pick(c3, c, a);
  const T* const high = Pick(c4, b, d);
  const T* const left = Pick(c3, a, Pick(c4, c, b));
  const T* const right = Pick(c4, d, Pick(c3, b, c));
  const bool c5 = less(*right, *left);
  CopyOne(to, low);
  CopyOne(to + 1, Pick(c5, right, left));
  CopyOne(to + 2, Pick(c5, left, right));
  CopyOne(to + 3, high);
}

template<typename T, typename Less>
void MergeHalves(const T* from, size_t n, T* to, const Less& less) {
  const size_t half = n / 2;
  const T* left = from;
  const T* right = from + half;
  const T* left_last = right - 1;
  const T* right_last = from + n - 1;
  T* front = to;
  T* back = to + n - 1;
  for (size_t i = 0; i < half; ++i) {
    const bool take_right = less(*right, *left);
    CopyOne(front++, Pick(take_right, right, left));
    right += take_right;
    left += !take_right;
    const bool take_left = less(*right_last, *left_last);
    CopyOne(back--, Pick(take_left, left_last, right_last));
    left_last -= take_left;
    right_last -= !take_left;
  }
  if (n % 2 != 0) {
    CopyOne(front, left <= left_last ? left : right);
  }
}

template<typename T>
inline constexpr bool kNetworked = sizeof(T) <= sizeof(uint64_t);

template<typename T, typename Less>
void SmallSort(T* items, size_t n, const Less& less) {
  if (n < 2) {
    return;
  }
  const size_t half = n / 2;
  if constexpr (kNetworked<T>) {
    const auto sort_part = [&](T* part, size_t size) {
      size_t sorted = 1;
      if (size >= 13) {
        RunNetwork(part, kNetwork13, less);
        sorted = 13;
      } else if (size >= 9) {
        RunNetwork(part, kNetwork9, less);
        sorted = 9;
      }
      InsertionSort(part, size, sorted, less);
    };
    if (n < 18) {
      sort_part(items, n);
      return;
    }
    Scratch<T, kSmallSort> merged;
    sort_part(items, half);
    sort_part(items + half, n - half);
    MergeHalves(items, n, merged.Data(), less);
    std::memcpy(static_cast<void*>(items), merged.bytes, n * sizeof(T));
  } else {
    Scratch<T, kSmallSort + 16> scratch;
    T* const parts = scratch.Data();
    size_t sorted = 1;
    if (sizeof(T) <= 16 && n >= 16) {
      T* const fours = parts + n;
      for (const size_t from : {size_t{0}, half}) {
        Sort4Into(items + from, fours, less);
        Sort4Into(items + from + 4, fours + 4, less);
        MergeHalves(fours, 8, parts + from, less);
      }
      sorted = 8;
    } else if (n >= 8) {
      Sort4Into(items, parts, less);
      Sort4Into(items + half, parts + half, less);
      sorted = 4;
    } else {
      CopyOne(parts, items);
      CopyOne(parts + half, items + half);
    }
    for (const size_t from : {size_t{0}, half}) {
      const size_t size = from == 0 ? half : n - half;
      for (size_t i = sorted; i < size; ++i) {
        CopyOne(parts + from + i, items + from + i);
        InsertTail(parts + from, parts + from + i, less);
      }
    }
    MergeHalves(parts, n, items, less);
  }
}

template<typename T, typename Less>
const T* Median(const T* a, const T* b, const T* c, const Less& less) {
  const bool x = less(*a, *b);
  const bool y = less(*a, *c);
  if (x != y) {
    return a;
  }
  return less(*b, *c) != x ? c : b;
}

template<typename T, typename Less>
const T* MedianOfSamples(const T* a, const T* b, const T* c, size_t n,
                         const Less& less) {
  if (n * 8 >= kPivotRecursion) {
    const size_t step = n / 8;
    a = MedianOfSamples(a, a + step * 4, a + step * 7, step, less);
    b = MedianOfSamples(b, b + step * 4, b + step * 7, step, less);
    c = MedianOfSamples(c, c + step * 4, c + step * 7, step, less);
  }
  return Median(a, b, c, less);
}

template<typename T, typename Less>
size_t ChoosePivot(const T* items, size_t n, const Less& less) {
  const size_t step = n / 8;
  const T* const a = items;
  const T* const b = items + step * 4;
  const T* const c = items + step * 7;
  const T* const pivot = n < kPivotRecursion
                           ? Median(a, b, c, less)
                           : MedianOfSamples(a, b, c, step, less);
  return static_cast<size_t>(pivot - items);
}

template<typename T, typename Less>
size_t PartitionByMoving(T* items, size_t n, const T& pivot, const Less& less) {
  if (n == 0) {
    return 0;
  }
  Scratch<T, 1> first;
  CopyOne(first.Data(), items);
  T* gap = items;
  size_t below = 0;
  const auto place = [&](T* at, bool left) {
    T* const to = items + below;
    std::memmove(static_cast<void*>(gap), static_cast<const void*>(to),
                 sizeof(T));
    CopyOne(to, at);
    gap = at;
    below += left;
  };
  bool left[kBlock];
  for (size_t i = 1; i < n; i += kBlock) {
    const size_t size = std::min(kBlock, n - i);
    for (size_t j = 0; j < size; ++j) {
      left[j] = less(items[i + j], pivot);
    }
    for (size_t j = 0; j < size; ++j) {
      place(items + i + j, left[j]);
    }
  }
  place(first.Data(), less(*first.Data(), pivot));
  return below;
}

template<typename Wanted>
IRS_FORCE_INLINE uint64_t MaskOf(Wanted&& wanted) {
  alignas(32) std::array<int8_t, kBlock> flags;
  for (size_t i = 0; i < kBlock; ++i) {
    flags[i] = wanted(i) ? -1 : 0;
  }
  const auto halves = std::bit_cast<std::array<simd::I8x32, 2>>(flags);
  return uint64_t{simd::MoveMask(halves[1] < 0)} << 32 |
         simd::MoveMask(halves[0] < 0);
}

struct SplitItems {
  size_t below;
  bool looked_split;
};

template<typename T, typename Less>
SplitItems Partition(T* items, size_t n, const T& pivot, const Less& less) {
  T* left = items;
  T* right = items + n;
  uint64_t left_misplaced = 0;
  uint64_t right_misplaced = 0;
  size_t swaps = 0;
  while (static_cast<size_t>(right - left) >= 2 * kBlock) {
    T* const right_block = right - kBlock;
    if (left_misplaced == 0) {
      left_misplaced = MaskOf([&](size_t i) { return !less(left[i], pivot); });
    }
    if (right_misplaced == 0) {
      right_misplaced =
        MaskOf([&](size_t i) { return less(right_block[i], pivot); });
    }
    const int pairs =
      std::min(std::popcount(left_misplaced), std::popcount(right_misplaced));
    for (int pair = 0; pair < pairs; ++pair) {
      std::swap(left[std::countr_zero(left_misplaced)],
                right_block[std::countr_zero(right_misplaced)]);
      left_misplaced &= left_misplaced - 1;
      right_misplaced &= right_misplaced - 1;
    }
    swaps += static_cast<size_t>(pairs);
    left += left_misplaced == 0 ? kBlock : 0;
    right -= right_misplaced == 0 ? kBlock : 0;
  }
  const bool has_blocks = n >= 2 * kBlock;
  while (has_blocks && left != right && less(*left, pivot)) {
    ++left;
  }
  const size_t below =
    static_cast<size_t>(left - items) +
    PartitionByMoving(left, static_cast<size_t>(right - left), pivot, less);
  return {below, has_blocks && swaps == 0};
}

template<typename T, typename Less>
SplitItems SplitAt(T* items, size_t n, size_t pivot, const Less& less) {
  std::swap(items[0], items[pivot]);
  const T kept = items[0];
  const SplitItems split = Partition(items + 1, n - 1, kept, less);
  std::swap(items[0], items[split.below]);
  return split;
}

template<typename T, typename Less>
IRS_NO_INLINE bool FinishIfOrdered(T* items, size_t n, const Less& less) {
  constexpr size_t kMostMoves = 8;
  size_t end = 1;
  while (end < n && !less(items[end - 1], items[end])) {
    ++end;
  }
  if (end >= n) {
    if (n > 1 && less(items[n - 1], items[0])) {
      std::reverse(items, items + n);
    }
    return true;
  }
  size_t moves = 0;
  for (end = 1; end < n; ++end) {
    if (!less(items[end], items[end - 1])) {
      continue;
    }
    const T item = items[end];
    size_t at = end;
    do {
      items[at] = items[at - 1];
      --at;
      ++moves;
    } while (at != 0 && moves <= kMostMoves && less(item, items[at - 1]));
    items[at] = item;
    if (moves > kMostMoves) {
      return false;
    }
  }
  return true;
}

template<typename T, typename Less>
void QuickSort(T* items, size_t n, const T* ancestor, uint32_t limit,
               const Less& less) {
  while (n > kSmallSort) {
    if (limit-- == 0) {
      std::make_heap(items, items + n, less);
      std::sort_heap(items, items + n, less);
      return;
    }
    const size_t pivot = ChoosePivot(items, n, less);
    if (ancestor && !less(*ancestor, items[pivot])) {
      const auto not_above = [&](const T& lhs, const T& rhs) {
        return !less(rhs, lhs);
      };
      const size_t equal = SplitAt(items, n, pivot, not_above).below + 1;
      items += equal;
      n -= equal;
      ancestor = nullptr;
      continue;
    }
    const auto [below, looked_split] = SplitAt(items, n, pivot, less);
    if (!looked_split || !FinishIfOrdered(items, below, less)) [[likely]] {
      QuickSort(items, below, ancestor, limit, less);
    }
    ancestor = items + below;
    items += below + 1;
    n -= below + 1;
    if (looked_split && FinishIfOrdered(items, n, less)) [[unlikely]] {
      return;
    }
  }
  SmallSort(items, n, less);
}

template<typename T, typename Less>
void SortByComparing(T* items, size_t n, const Less& less) {
  const auto limit = 2 * static_cast<uint32_t>(std::bit_width(n));
  QuickSort<T>(items, n, nullptr, limit, less);
}

}  // namespace detail
}  // namespace irs::ordering
