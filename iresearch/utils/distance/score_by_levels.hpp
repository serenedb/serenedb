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
#include <limits>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/prefetch.hpp"

namespace irs {

inline constexpr size_t kLevelRows = 64;

struct ScoreLevel {
  uint32_t index;
  uint32_t begin;
  uint32_t width;
};

template<typename Sum, typename Rows>
IRS_FORCE_INLINE void ScoreByLevels(const Rows& rows, size_t n, uint32_t width,
                                    score_t bar, score_t* out) noexcept {
  SDB_ASSERT(n <= kLevelRows);
  const uint32_t d = rows.d;
  const auto fetch = [&](const auto* x, uint32_t begin) IRS_FORCE_INLINE {
    if (begin < d) {
      PrefetchLines(x + begin, std::min(d - begin, width) * sizeof(*x));
    }
  };
  const auto fetch_row = [&](size_t i) IRS_FORCE_INLINE {
    const auto* x = rows.Row(i);
    fetch(x, 0);
    fetch(x, width);
    rows.FetchNorms(i);
  };
  Sum sums[kLevelRows];
  typename Rows::Head heads[kLevelRows];
  uint8_t live[kLevelRows];
  for (size_t i = 0; i < n; ++i) {
    sums[i] = {};
    heads[i] = {};
    live[i] = static_cast<uint8_t>(i);
  }
  for (size_t i = 0; i < std::min(n, Rows::kAhead); ++i) {
    fetch_row(i);
  }
  size_t alive = n;
  for (uint32_t index = 0, begin = 0; alive != 0; ++index, begin += width) {
    const ScoreLevel level{
      .index = index,
      .begin = begin,
      .width = std::min(width, d - begin),
    };
    const bool last = begin + level.width == d;
    size_t kept = 0;
    for (size_t j = 0; j < alive; ++j) {
      if (index == 0 && j + Rows::kAhead < alive) {
        fetch_row(j + Rows::kAhead);
      }
      const auto i = live[j];
      const auto* x = rows.Row(i);
      auto sum = sums[i];
      const float partial = rows.Add(sum, x, level);
      if (last) {
        out[i] = rows.Score(partial);
        continue;
      }
      auto head = heads[i];
      if (rows.Bound(i, x, level, partial, head) < bar) {
        out[i] = std::numeric_limits<score_t>::lowest();
        continue;
      }
      fetch(x, begin + 2 * width);
      sums[i] = sum;
      heads[i] = head;
      live[kept++] = i;
    }
    alive = kept;
  }
}

}  // namespace irs
