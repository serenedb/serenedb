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
/// Copyright holder is SereneDB GmbH
////////////////////////////////////////////////////////////////////////////////

#pragma once

#ifdef __AVX2__
#include <immintrin.h>
#endif

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <type_traits>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

template<typename T>
inline constexpr bool kLanes32 =
  std::is_same_v<T, uint32_t> || std::is_same_v<T, int32_t>;

template<size_t W, typename T>
  requires kLanes32<T>
IRS_FORCE_INLINE uint32_t CountLess(const T* begin,
                                    std::type_identity_t<T> value) noexcept {
  static_assert(W % 16 == 0);
#ifdef __AVX2__
  const auto ordered = [](__m256i lanes) IRS_FORCE_INLINE {
    if constexpr (std::is_signed_v<T>) {
      return lanes;
    } else {
      return _mm256_xor_si256(
        lanes, _mm256_set1_epi32(std::numeric_limits<int32_t>::min()));
    }
  };
  const __m256i target = ordered(_mm256_set1_epi32(value));
  const auto less = [&](size_t j) IRS_FORCE_INLINE {
    return _mm256_cmpgt_epi32(
      target,
      ordered(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(begin + j))));
  };
  uint32_t count = 0;
  size_t i = 0;
  for (; i + 32 <= W; i += 32) {
    const __m256i low = _mm256_packs_epi32(less(i), less(i + 8));
    const __m256i high = _mm256_packs_epi32(less(i + 16), less(i + 24));
    count += std::popcount(static_cast<uint32_t>(
      _mm256_movemask_epi8(_mm256_packs_epi16(low, high))));
  }
  if constexpr (W % 32 != 0) {
    count += std::popcount(static_cast<uint32_t>(_mm256_movemask_epi8(
               _mm256_packs_epi32(less(i), less(i + 8))))) /
             2;
  }
  return count;
#else
  using Lanes = simd::Vec<T, 8>;
  const Lanes target = Lanes{} + value;
  simd::I32x8 acc{};
  for (size_t j = 0; j != W; j += 8) {
    acc += (simd::I32x8)(simd::Load<Lanes>(begin + j) < target);
  }
  int32_t sum = 0;
  for (size_t lane = 0; lane != 8; ++lane) {
    sum += acc[lane];
  }
  return static_cast<uint32_t>(-sum);
#endif
}

inline constexpr size_t kLowerBoundGroup = 32;

template<size_t N, typename T>
IRS_FORCE_INLINE size_t
LowerBoundGroup(const T* begin, std::type_identity_t<T> value) noexcept {
  static_assert(N > kLowerBoundGroup && N % kLowerBoundGroup == 0);
  if constexpr (std::is_signed_v<T>) {
    SDB_ASSERT(value >= 0);
  }
  const uint32_t key = value;
  size_t group = 0;
  for (size_t g = 1; g != N / kLowerBoundGroup; ++g) {
    const uint32_t last = begin[g * kLowerBoundGroup - 1];
    group += last < key;
  }
  return group;
}

template<size_t N, typename It, typename T, typename Cmp = std::less<>>
IRS_FORCE_INLINE It BranchlessLowerBound(It begin, const T& value,
                                         Cmp&& compare = {}) {
  static_assert(std::has_single_bit(N));
  if constexpr (N > kLowerBoundGroup && std::is_pointer_v<It> && kLanes32<T> &&
                std::is_same_v<std::remove_const_t<std::remove_pointer_t<It>>,
                               T> &&
                std::is_same_v<std::remove_cvref_t<Cmp>, std::less<>>) {
    begin += LowerBoundGroup<N>(begin, value) * kLowerBoundGroup;
    return begin + CountLess<kLowerBoundGroup>(begin, value);
  } else {
    for (size_t step = N / 2; step != 0; step /= 2) {
      begin = __builtin_unpredictable(compare(begin[step], value))
                ? begin + step
                : begin;
    }
    return begin + compare(*begin, value);
  }
}

template<typename T>
IRS_FORCE_INLINE uint32_t NotBelowLanes(const T* begin,
                                        std::type_identity_t<T> key) noexcept {
  static_assert(kLanes32<T>);
  return simd::MoveMask(simd::Load<simd::Vec<T, 8>>(begin) >= key);
}

template<typename T>
IRS_FORCE_INLINE T* ScanNotBelow(T* begin, T* end,
                                 const std::remove_const_t<T>& value) noexcept {
  while (begin != end && *begin < value) {
    ++begin;
  }
  return begin;
}

template<typename T>
IRS_FORCE_INLINE T* ScanNotBelow(T* begin,
                                 const std::remove_const_t<T>& value) noexcept {
  while (*begin < value) {
    ++begin;
  }
  return begin;
}

template<typename It, typename Pred>
IRS_FORCE_INLINE It PartitionPoint(It begin, size_t len, Pred&& pred) {
  if (len == 0) {
    return begin;
  }
  const auto end = begin + len;
  size_t step = std::bit_floor(len);
  if (step != len && pred(begin[step])) {
    const auto rest = len - step - 1;
    if (rest == 0) {
      return end;
    }
    step = std::bit_ceil(rest);
    begin = end - step;
  }
  for (step /= 2; step != 0; step /= 2) {
    if (pred(begin[step])) {
      begin += step;
    }
  }
  return begin + pred(*begin);
}

template<typename It, typename Pred>
IRS_FORCE_INLINE It BranchlessPartitionPoint(It begin, size_t len,
                                             Pred&& pred) {
  if (len == 0) {
    return begin;
  }
  const auto end = begin + len;
  size_t step = std::bit_floor(len);
  if (step != len) {
    const bool right = __builtin_unpredictable(pred(begin[step]));
    const size_t tail = std::bit_ceil(len - step - 1);
    begin = right ? end - tail : begin;
    step = right ? tail : step;
  }
  for (step /= 2; step != 0; step /= 2) {
    __builtin_prefetch(&begin[step / 4]);
    __builtin_prefetch(&begin[step / 2 + step / 4]);
    __builtin_prefetch(&begin[step + step / 4]);
    __builtin_prefetch(&begin[step + step / 2 + step / 4]);
    begin = __builtin_unpredictable(pred(begin[step])) ? begin + step : begin;
  }
  return begin + pred(*begin);
}

template<typename Pred>
IRS_FORCE_INLINE size_t PartitionIndex(size_t lo, size_t hi, Pred&& pred) {
  size_t base = lo;
  size_t len = hi - lo + 1;
  while (len > 1) {
    const size_t half = len / 2;
    base += __builtin_unpredictable(pred(base + half - 1)) ? half : 0;
    len -= half;
  }
  return base;
}

template<typename Pred>
IRS_FORCE_INLINE size_t GallopIndex(size_t from, size_t hi, Pred&& pred,
                                    size_t step = 1) {
  if (from >= hi || !pred(from)) {
    return from;
  }
  size_t lo = from + 1;
  while (lo + step - 1 < hi && pred(lo + step - 1)) {
    lo += step;
    step *= 2;
  }
  return PartitionIndex(lo, std::min(lo + step - 1, hi), pred);
}

template<typename Pred>
size_t GallopWithin(size_t from, size_t hi, size_t error, Pred&& pred) {
  if (from >= hi || !pred(from)) {
    return from;
  }
  size_t lo = from + 1;
  for (size_t step = error; hi - lo > error; step *= 2) {
    const bool asks_last = step == 4 * error;
    const size_t probe =
      asks_last ? hi - 1 : lo + std::min(step, (hi - lo) / 2);
    if (pred(probe)) {
      lo = probe + 1;
      continue;
    }
    hi = probe;
    if (!asks_last) {
      break;
    }
  }
  while (hi - lo > error) {
    const size_t middle = lo + (hi - lo) / 2;
    if (pred(middle)) {
      lo = middle + 1;
    } else {
      hi = middle;
    }
  }
  return lo;
}

template<size_t N, typename T>
IRS_FORCE_INLINE T* LeafLowerBound(
  T* first, T* last, const std::remove_const_t<T>& value) noexcept {
  const auto len = static_cast<size_t>(last - first);
  if (len == N) [[likely]] {
    return BranchlessLowerBound<N>(first, value);
  }
  return first + PartitionIndex(0, len, [&](size_t i) IRS_FORCE_INLINE {
           return first[i] < value;
         });
}

template<size_t N, typename T>
IRS_FORCE_INLINE T* LeafLowerBound(
  T* first, T* last, T* from, const std::remove_const_t<T>& value) noexcept {
  if (static_cast<size_t>(last - first) == N) [[likely]] {
    return BranchlessLowerBound<N>(first, value);
  }
  return ScanNotBelow(from, last, value);
}

}  // namespace irs
