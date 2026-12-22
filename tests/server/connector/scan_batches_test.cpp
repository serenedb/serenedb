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

#include <array>
#include <cstdint>
#include <numeric>
#include <thread>
#include <utility>
#include <vector>

#include "connector/scan/scan_state.h"
#include "gtest/gtest.h"

namespace sdb::connector {
namespace {

SegmentRowGroups Groups(uint64_t count) {
  SegmentRowGroups groups;
  groups.row_group_size = 100;
  groups.docs = groups.row_group_size * count;
  return groups;
}

TEST(ScanBatches, UnitsAreClaimedInTheOrderOfTheTable) {
  const auto five = Groups(5);
  const auto two = Groups(2);
  const auto four = Groups(4);
  const std::array<uint32_t, 2> live{1, 3};
  ScanUnits units;
  units.Reserve(3);
  units.AddSegment(7, five, {}, false);
  units.AddSegment(8, two, {}, true);
  units.AddSegment(9, four, live, false);
  units.Seal(10, 2);
  EXPECT_EQ(0, units.Claimed());

  struct Worker {
    ScanUnits::Range claimed;
    uint32_t run = 0;
  };
  std::array<Worker, 2> workers;
  using SegmentAndGroup = std::pair<uint32_t, uint32_t>;
  std::vector<SegmentAndGroup> claimed;
  for (uint32_t i = 0; i != units.Size(); ++i) {
    auto& worker = workers[i % 3 == 0];
    ASSERT_TRUE(units.ClaimNext(worker.claimed, worker.run));
    EXPECT_EQ(i, worker.claimed.next);
    EXPECT_EQ(i + 1, worker.claimed.end);
    EXPECT_EQ(i + 1, units.Claimed());
    const auto unit = units.At(worker.run, i);
    claimed.emplace_back(unit.seg, unit.rg_begin);
  }
  EXPECT_EQ((std::vector<SegmentAndGroup>{
              {7, 0}, {7, 1}, {7, 2}, {7, 3}, {7, 4}, {8, 0}, {9, 1}, {9, 3}}),
            claimed);
  for (auto& worker : workers) {
    EXPECT_FALSE(units.ClaimNext(worker.claimed, worker.run));
  }
  EXPECT_EQ(units.Size(), units.Claimed());
}

TEST(ScanBatches, EveryThreadClaimsRisingUnits) {
  constexpr uint32_t kThreads = 8;
  constexpr uint32_t kSegments = 50;
  const auto groups = Groups(40);
  ScanUnits units;
  units.Reserve(kSegments);
  for (uint32_t seg = 0; seg != kSegments; ++seg) {
    units.AddSegment(seg, groups, {}, false);
  }
  units.Seal(kSegments, kThreads);
  std::array<std::vector<uint32_t>, kThreads> claimed;
  {
    std::vector<std::jthread> threads;
    for (auto& own : claimed) {
      threads.emplace_back([&units, &own] {
        ScanUnits::Range range;
        for (uint32_t run = 0; units.ClaimNext(range, run);) {
          own.push_back(range.next);
        }
      });
    }
  }
  std::vector<uint32_t> all;
  for (const auto& own : claimed) {
    EXPECT_TRUE(absl::c_is_sorted(own));
    all.insert(all.end(), own.begin(), own.end());
  }
  absl::c_sort(all);
  std::vector<uint32_t> expected(units.Size());
  std::iota(expected.begin(), expected.end(), 0);
  EXPECT_EQ(expected, all);
}

}  // namespace
}  // namespace sdb::connector
