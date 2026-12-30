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

#include <bit>
#include <cstddef>
#include <cstdint>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {

template<typename U>
using Lanes = simd::Vec<U, 32 / sizeof(U)>;

template<typename U>
inline constexpr size_t kLaneCount = sizeof(Lanes<U>) / sizeof(U);

template<typename U, typename S>
IRS_FORCE_INLINE Lanes<U> ConvertLanes(const uint8_t* in) noexcept {
  if constexpr (sizeof(S) <= sizeof(U)) {
    return __builtin_convertvector(simd::Load<simd::Vec<S, kLaneCount<U>>>(in),
                                   Lanes<U>);
  } else {
    static_assert(sizeof(S) == 2 * sizeof(U));
    const auto low = std::bit_cast<Lanes<U>>(simd::Load<Lanes<S>>(in));
    const auto high =
      std::bit_cast<Lanes<U>>(simd::Load<Lanes<S>>(in + sizeof(Lanes<S>)));
    return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
      return __builtin_shufflevector(low, high, (2 * I)...);
    }(std::make_index_sequence<kLaneCount<U>>{});
  }
}

template<typename S, typename U>
size_t PrefixSumLanes(const uint8_t* in, size_t n, U& acc, U offset,
                      U* out) noexcept {
  Lanes<U> carry = Lanes<U>{} + acc;
  size_t i = 0;
  for (; i + kLaneCount<U> <= n; i += kLaneCount<U>) {
    auto sums = ConvertLanes<U, S>(in + i * sizeof(S)) + offset;
    simd::ScanCarry(sums, carry);
    simd::Store(out + i, sums);
  }
  acc = carry[0];
  return i;
}

template<typename U, typename S, bool kWrite>
U PrefixSum(const uint8_t* in, size_t n, U acc, U offset, U* out) noexcept {
  size_t i = 0;
  if constexpr (kWrite && sizeof(S) <= 2 * sizeof(U)) {
    i = PrefixSumLanes<S>(in, n, acc, offset, out);
  }
  for (; i < n; ++i) {
    acc = static_cast<U>(
      acc + static_cast<U>(simd::Load<S>(in + i * sizeof(S))) + offset);
    if constexpr (kWrite) {
      out[i] = acc;
    }
  }
  return acc;
}

}  // namespace irs
