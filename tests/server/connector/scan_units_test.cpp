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

TEST(ScanUnits, RunsAreCutAtRowGroupsAndClaimedInTheirOrder) {
  const auto five = Groups(5);
  const auto two = Groups(2);
  const auto four = Groups(4);
  const std::array<uint32_t, 2> live{1, 3};
  ScanUnits units;
  units.Reserve(4);
  EXPECT_TRUE(units.Add(7, five, {.begin = 0, .end = 250}, {}, false, 0));
  EXPECT_TRUE(units.Add(8, two, {.begin = 0, .end = 150}, {}, true, 250));
  EXPECT_FALSE(units.Add(8, two, {.begin = 150, .end = 200}, {}, true, 400));
  EXPECT_TRUE(units.Add(9, four, {.begin = 20, .end = 320}, live, false, 450));
  EXPECT_FALSE(units.Add(9, four, {.begin = 0, .end = 20}, live, false, 750));
  EXPECT_TRUE(units.Add(7, five, {.begin = 250, .end = 500}, {}, false, 770));
  units.Seal(10, 2);
  EXPECT_EQ(0, units.Claimed());

  struct Worker {
    ScanUnits::Range claimed;
    uint32_t run = 0;
  };
  std::array<Worker, 2> workers;
  using Rows = std::array<uint64_t, 5>;
  std::vector<Rows> claimed;
  for (uint32_t i = 0; i != units.Size(); ++i) {
    auto& worker = workers[i % 3 == 0];
    ASSERT_TRUE(units.ClaimNext(worker.claimed, worker.run));
    EXPECT_EQ(i, worker.claimed.next);
    EXPECT_EQ(i + 1, worker.claimed.end);
    EXPECT_EQ(i + 1, units.Claimed());
    EXPECT_EQ(worker.run, units.RunOf(i));
    const auto unit = units.At(worker.run, i);
    claimed.push_back({unit.seg, unit.rg_begin, unit.rows.begin, unit.rows.end,
                       units.RowsBefore(worker.run) + unit.rows.begin -
                         units.FirstRow(worker.run)});
  }
  EXPECT_EQ((std::vector<Rows>{
              {7, 0, 0, 100, 0},
              {7, 1, 100, 200, 100},
              {7, 2, 200, 250, 200},
              {8, 0, 0, 200, 250},
              {9, 1, 100, 200, 530},
              {9, 3, 300, 320, 730},
              {7, 2, 250, 300, 770},
              {7, 3, 300, 400, 820},
              {7, 4, 400, 500, 920},
            }),
            claimed);
  for (auto& worker : workers) {
    EXPECT_FALSE(units.ClaimNext(worker.claimed, worker.run));
  }
  EXPECT_EQ(units.Size(), units.Claimed());
}

TEST(ScanUnits, EveryThreadClaimsRisingUnits) {
  constexpr uint32_t kThreads = 8;
  constexpr uint32_t kSegments = 50;
  const auto groups = Groups(40);
  ScanUnits units;
  units.Reserve(kSegments);
  for (uint32_t seg = 0; seg != kSegments; ++seg) {
    units.Add(seg, groups, {.begin = 0, .end = groups.docs}, {}, false, 0);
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
