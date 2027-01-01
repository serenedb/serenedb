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
#include <cstddef>
#include <cstdint>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {

template<typename C, typename Keeps>
IRS_FORCE_INLINE void MaskEachWord(const C* values, size_t count,
                                   uint64_t* mask, Keeps&& keeps) noexcept {
  size_t first = 0;
  for (; first + 64 <= count; first += 64) {
    mask[first / 64] = keeps(values + first);
  }
  if (const size_t left = count - first; left != 0) {
    alignas(64) C some[64]{};
    std::copy_n(values + first, left, some);
    mask[first / 64] = keeps(some) & ((uint64_t{1} << left) - 1);
  }
}

template<typename C>
void MaskWithin(const C* values, size_t count, C least, C most,
                uint64_t* mask) noexcept {
  const auto span = static_cast<C>(most - least);
  WithAvx512([=] IRS_FORCE_INLINE {
    MaskEachWord(values, count, mask, [=](const C* some) IRS_FORCE_INLINE {
      using Lanes = simd::Vec<C, 64>;
      return simd::MoveMask(
        static_cast<Lanes>(simd::Load<Lanes>(some) - least) <= span);
    });
  });
}

}  // namespace irs::encoding
