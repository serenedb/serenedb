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

#include <gtest/gtest.h>

#include <array>
#include <cstddef>

#include "iresearch/utils/hash/probe.hpp"

namespace {

TEST(ProbeTest, WalksOverTheEndToTheKeyOrAFreeSlot) {
  constexpr int kFree = 0;
  const std::array<int, 8> slots{5, 6, kFree, 7, kFree, kFree, 3, 4};
  const auto slot_of = [&](size_t start, int key) {
    return irs::ProbeSlots(slots.size(), start, [&](size_t slot) {
      return slots[slot] == key || slots[slot] == kFree;
    });
  };
  EXPECT_EQ(slot_of(6, 3), 6);
  EXPECT_EQ(slot_of(6, 4), 7);
  EXPECT_EQ(slot_of(6, 6), 1);
  EXPECT_EQ(slot_of(6, 7), 2);
  EXPECT_EQ(slot_of(3, 7), 3);
  EXPECT_EQ(slot_of(6 + 8 * 1000, 5), 0);
}

}  // namespace
