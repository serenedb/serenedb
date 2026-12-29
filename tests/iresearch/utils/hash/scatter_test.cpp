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

#include <absl/algorithm/container.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "iresearch/utils/hash/scatter.hpp"

namespace {

TEST(ScatterTest, PlacesStayBelowTheirBound) {
  for (const size_t places : {1, 2, 3, 1000, 1'000'000}) {
    SCOPED_TRACE(places);
    std::vector<size_t> quarters(4);
    for (size_t number = 0; number < 1000; ++number) {
      const size_t place = irs::ScatteredPlace(number, places);
      ASSERT_LT(place, places);
      ++quarters[4 * place / places];
    }
    if (places >= 1000) {
      EXPECT_GT(*absl::c_min_element(quarters), 200);
    }
  }
}

TEST(ScatterTest, EvenlySpacedNumbersTakeDifferentSlots) {
  for (const size_t slots : {2, 1024, 65536}) {
    const auto shift = irs::ScatterShift(slots);
    for (const uint64_t step : {1, 8, 40, 64, 1000, 4096}) {
      SCOPED_TRACE(testing::Message() << slots << " slots, step " << step);
      std::vector<size_t> taken(slots);
      for (uint64_t number = 0; number < slots / 2; ++number) {
        const size_t slot = irs::ScatteredSlot(number * step, shift);
        ASSERT_LT(slot, slots);
        ++taken[slot];
      }
      EXPECT_LE(*absl::c_max_element(taken), 2);
    }
  }
}

}  // namespace
