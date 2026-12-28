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

#include "iresearch/formats/column/codecs/text/entry_ranges.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

namespace irs::codecs::text {

EntryRanges Normalize(EntryRanges ranges) {
  absl::c_sort(ranges);
  size_t kept = 0;
  for (const auto [lo, hi] : ranges) {
    if (lo >= hi) {
      continue;
    }
    if (kept != 0 && lo <= ranges[kept - 1].hi) {
      ranges[kept - 1].hi = std::max(ranges[kept - 1].hi, hi);
    } else {
      ranges[kept++] = {lo, hi};
    }
  }
  ranges.resize(kept);
  return ranges;
}

EntryRanges Intersect(std::span<const EntryRange> a,
                      std::span<const EntryRange> b) {
  EntryRanges out;
  size_t i = 0;
  size_t j = 0;
  while (i < a.size() && j < b.size()) {
    const auto lo = std::max(a[i].lo, b[j].lo);
    const auto hi = std::min(a[i].hi, b[j].hi);
    if (lo < hi) {
      out.emplace_back(lo, hi);
    }
    if (a[i].hi < b[j].hi) {
      ++i;
    } else {
      ++j;
    }
  }
  return out;
}

}  // namespace irs::codecs::text
