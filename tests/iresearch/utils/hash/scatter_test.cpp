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
  for (const auto place_of : {&irs::ScatteredPlace, &irs::RandomPlace}) {
    for (const size_t places :
         {size_t{1}, size_t{2}, size_t{3}, size_t{1000}, size_t{1} << 40}) {
      SCOPED_TRACE(places);
      std::vector<size_t> quarters(4);
      for (size_t number = 0; number < 1000; ++number) {
        const size_t place = place_of(number, places);
        ASSERT_LT(place, places);
        ++quarters[4 * place / places];
      }
      if (places >= 1000) {
        EXPECT_GT(*absl::c_min_element(quarters), 200);
      }
    }
  }
}

TEST(ScatterTest, OnlyRandomPlacesMeet) {
  constexpr size_t kPlaces = 1000;
  std::vector<size_t> scattered(kPlaces);
  std::vector<size_t> random(kPlaces);
  for (size_t number = 0; number < kPlaces; ++number) {
    ++scattered[irs::ScatteredPlace(number, kPlaces)];
    ++random[irs::RandomPlace(number, kPlaces)];
  }
  EXPECT_LE(*absl::c_max_element(scattered), 2);
  const auto empty = absl::c_count(random, 0);
  EXPECT_GT(empty, 300);
  EXPECT_LT(empty, 440);
}

TEST(ScatterTest, NumbersInARowTakeDifferentSlots) {
  for (const size_t slots : {2, 1024, 65536}) {
    const auto shift = irs::ScatterShift(slots);
    std::vector<size_t> taken(slots);
    for (uint64_t number = 0; number < slots / 2; ++number) {
      const size_t slot = irs::ScatteredSlot(number, shift);
      ASSERT_LT(slot, slots);
      ++taken[slot];
    }
    EXPECT_LE(*absl::c_max_element(taken), 2) << slots;
  }
}

}  // namespace
