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

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {

template<typename T>
validity_t AdjacentDifferences(const T* data) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  if constexpr (std::is_integral_v<T>) {
    using V =
      irs::simd::Vec<std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>,
                     32 / sizeof(T)>;
    validity_t equal = 0;
    for (idx_t lane = 0; lane < BITS; lane += irs::simd::kLanes<V>) {
      const auto next = irs::simd::Load<V>(data + lane + 1);
      const auto current = irs::simd::Load<V>(data + lane);
      equal |= validity_t(irs::simd::MoveMask(next == current)) << lane;
    }
    return ~equal;
  } else {
    validity_t differs = 0;
    for (idx_t pair = 0; pair < BITS; pair++) {
      differs |= validity_t(!Equals::Operation(data[pair + 1], data[pair]))
                 << pair;
    }
    return differs;
  }
}

template<typename T>
void MarkRunStarts(const T* data, idx_t count, validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto pairs = count - 1;
  validity_t carry = 0;
  idx_t word = 0;
  for (; word < pairs / BITS; word++) {
    const auto differs = AdjacentDifferences(data + word * BITS);
    starts[word] |= differs << 1 | carry;
    carry = differs >> (BITS - 1);
  }
  validity_t differs = 0;
  for (idx_t pair = word * BITS; pair < pairs; pair++) {
    differs |= validity_t(!Equals::Operation(data[pair + 1], data[pair]))
               << (pair - word * BITS);
  }
  starts[word] |= differs << 1 | carry;
}

}  // namespace duckdb
