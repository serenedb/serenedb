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

#include <roaring/bitset_util.h>

#include <algorithm>
#include <bit>
#include <cstdint>

#include "iresearch/search/bitset/window.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/lower_bound.hpp"

namespace irs::docs_mask {

template<bool kAndNot>
IRS_FORCE_INLINE void Apply(uint64_t& word, uint64_t bits) noexcept {
  if constexpr (kAndNot) {
    word &= ~bits;
  } else {
    word |= bits;
  }
}

template<bool kAndNot>
IRS_FORCE_INLINE void ApplyRange(uint64_t* IRS_RESTRICT words, uint32_t first,
                                 uint32_t last) noexcept {
  if constexpr (kAndNot) {
    roaring::internal::bitset_reset_range(words, first, last);
  } else {
    roaring::internal::bitset_set_range(words, first, last);
  }
}

inline IRS_FORCE_INLINE uint32_t* Sequence(
  uint32_t first, uint32_t count, uint32_t* IRS_RESTRICT out) noexcept {
  for (uint32_t i = 0; i != count; ++i) {
    out[i] = first + i;
  }
  return out + count;
}

inline IRS_FORCE_INLINE uint32_t* LiveWord(
  uint32_t offset, uint64_t live, uint32_t* IRS_RESTRICT out) noexcept {
  if (live == ~uint64_t{0}) {
    return Sequence(offset, 64, out);
  }
  return MaterializeWord(offset, live, out);
}

template<bool kAndNot>
inline void ApplyWords(const uint64_t* IRS_RESTRICT src, uint32_t src_words,
                       uint32_t src_base, uint32_t lo, uint32_t hi,
                       uint32_t min, uint32_t max,
                       uint64_t* IRS_RESTRICT dst) noexcept {
  const uint32_t first = (lo - min) / 64;
  const uint32_t last = (hi - min + 63) / 64;
  const uint32_t full = (max - min) / 64;
  const int32_t offset = min - src_base;
  const auto stop = std::min(last, full);
  auto w = first;
  if (const int32_t at = offset + w * 64; w < stop && at < 0) {
    Apply<kAndNot>(dst[w], detail::WordAt(src, src_words, at));
    ++w;
  }
  if (w < stop) {
    const int32_t start = offset + w * 64;
    SDB_ASSERT(start >= 0);
    auto* IRS_RESTRICT out = dst + w;
    const auto count = stop - w;
    for (uint32_t i = 0; i != count; ++i) {
      Apply<kAndNot>(out[i], detail::WordAt(src, src_words, start + i * 64));
    }
  }
  if (last > full) {
    Apply<kAndNot>(
      dst[full],
      detail::WordAt(src, src_words, offset + full * 64) & TailMask(max - min));
  }
}

template<typename T, typename Less>
IRS_FORCE_INLINE uint32_t LowerBound(const T* values, uint32_t len,
                                     Less&& less) noexcept {
  return static_cast<uint32_t>(BranchlessPartitionPoint(values, len, less) -
                               values);
}

template<typename T, typename Less>
IRS_FORCE_INLINE uint32_t Gallop(const T* values, uint32_t from, uint32_t len,
                                 Less&& less) noexcept {
  constexpr uint32_t kLanes = 16;
  SDB_ASSERT(from != 0 && less(values[from - 1]));
  auto lo = from - 1;
  uint32_t step = 1;
  for (auto hi = lo + step; hi < len; hi = lo + step) {
    if (!less(values[hi])) {
      while (step > kLanes) {
        step /= 2;
        if (less(values[lo + step])) {
          lo += step;
        }
      }
      if (step == kLanes) {
        const T* window = values + lo + 1;
        uint32_t below = 0;
        for (uint32_t i = 0; i != kLanes; ++i) {
          below += less(window[i]);
        }
        return lo + 1 + below;
      }
      while (step > 1) {
        step /= 2;
        if (less(values[lo + step])) {
          lo += step;
        }
      }
      return lo + 1;
    }
    lo = hi;
    step *= 2;
  }
  const T* tail = values + lo + 1;
  return lo + 1 +
         static_cast<uint32_t>(PartitionPoint(tail, len - lo - 1, less) - tail);
}

}  // namespace irs::docs_mask
