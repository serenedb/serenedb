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

#include "iresearch/search/boolean/clause_rank.hpp"

#include <absl/algorithm/container.h>

namespace irs::detail {

void SortByCost(std::span<ClauseRank> ranks) noexcept {
  absl::c_sort(ranks, [](const ClauseRank& lhs, const ClauseRank& rhs) {
    return lhs.cost < rhs.cost;
  });
}

void SortByBound(std::span<LeafBound> bounds) noexcept {
  absl::c_sort(bounds, [](const LeafBound& lhs, const LeafBound& rhs) {
    return lhs.max > rhs.max;
  });
}

}  // namespace irs::detail
