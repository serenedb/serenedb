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
#include <bit>

#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/utils/bit_utils.hpp"

namespace duckdb {

//! The number of valid rows of the mask in [from, to).
inline idx_t CountValid(const ValidityMask& mask, idx_t from, idx_t to) {
  D_ASSERT(from <= to);
  if (mask.CannotHaveNull() || from == to) {
    return to - from;
  }
  constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  constexpr auto ALL = ValidityMask::ValidityBuffer::MAX_ENTRY;
  const auto* data = mask.GetData();
  auto entry = from / BITS;
  const auto last = (to - 1) / BITS;
  auto word = data[entry] & (ALL << (from % BITS));
  idx_t valid = 0;
  while (entry != last) {
    valid += static_cast<idx_t>(std::popcount(word));
    word = data[++entry];
  }
  if (const auto ragged = to % BITS; ragged != 0) {
    word &= ALL >> (BITS - ragged);
  }
  return valid + static_cast<idx_t>(std::popcount(word));
}

template<typename VISIT>
IRS_FORCE_INLINE void ForEachWord(const ValidityMask& mask, idx_t from,
                                  idx_t to, VISIT&& visit) {
  constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  for (idx_t row = from; row < to;) {
    const auto rows = std::min(BITS - row % BITS, to - row);
    visit(row, rows,
          (mask.GetValidityEntryUnsafe(row / BITS) >> row % BITS) &
            (~validity_t(0) >> (BITS - rows)));
    row += rows;
  }
}

template<typename VISIT>
IRS_FORCE_INLINE void ForEachNull(const ValidityMask& mask, idx_t from,
                                  idx_t to, VISIT&& visit) {
  ForEachWord(
    mask, from, to,
    [&](idx_t row, idx_t rows, validity_t valid) IRS_FORCE_INLINE {
      irs::ForEachSetBit(
        ~valid & (~validity_t(0) >> (ValidityMask::BITS_PER_VALUE - rows)),
        [&](idx_t bit) IRS_FORCE_INLINE { visit(row + bit); });
    });
}

}  // namespace duckdb
