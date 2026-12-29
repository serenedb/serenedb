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
#include <absl/random/random.h>
#include <absl/synchronization/notification.h>
#include <absl/time/clock.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <numeric>
#include <optional>
#include <span>
#include <stdexcept>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"

namespace sdb::connector {
namespace {

constexpr uint32_t kGroups = 64;
constexpr uint32_t kThreads = 8;

duckdb::RowGroupOrderKey Key(int64_t value) {
  return duckdb::RowGroupOrderKeys::Get(duckdb::Value::BIGINT(value),
                                        duckdb::OrderType::ASCENDING,
                                        duckdb::OrderByNullType::NULLS_LAST);
}

class ScanUnitsTest : public ::testing::Test {
 protected:
  ScanUnitsTest() {
    _groups.row_group_size = 100;
    _groups.docs = _groups.row_group_size * kGroups;
    _units.Reserve(1);
    _units.Add(0, _groups, {.end = _groups.docs}, {}, false, 0);
    _units.Seal(1, kThreads);
    _units.Order({Key(0)});
  }

  template<typename KeysOf>
  bool Claim(uint32_t& unit, KeysOf&& keys_of) {
    ScanUnits::OrderCursor cursor;
    ScanUnits::Range range;
    uint32_t run = 0;
    const bool claimed = _units.ClaimOrdered(
      cursor, range, run, keys_of,
      [](const duckdb::RowGroupOrderKey&) { return false; });
    unit = range.next;
    return claimed;
  }

  static void FallingKeys(const duckdb::RowGroupOrderKey&,
                          std::span<const ScanUnit> units,
                          std::span<duckdb::RowGroupOrderKey> keys) {
    for (size_t i = 0; i != units.size(); ++i) {
      keys[i] = Key(int64_t{kGroups} - units[i].rg_begin);
    }
  }

  SegmentRowGroups _groups;
  ScanUnits _units;
};

TEST_F(ScanUnitsTest, ThreadsWaitWhileTheOnlySegmentIsOrdered) {
  absl::Notification ordering;
  std::vector<uint32_t> units(kThreads, kGroups);
  std::atomic_uint32_t claimed = 0;
  std::vector<std::jthread> threads;
  threads.emplace_back([&] {
    claimed += Claim(units[0], [&](const auto& segment, auto run, auto keys) {
      ordering.Notify();
      absl::SleepFor(absl::Milliseconds(50));
      FallingKeys(segment, run, keys);
    });
  });
  for (uint32_t t = 1; t != kThreads; ++t) {
    threads.emplace_back([&, t] {
      ordering.WaitForNotification();
      claimed += Claim(units[t], &FallingKeys);
    });
  }
  threads.clear();
  EXPECT_EQ(kThreads, claimed);
  absl::c_sort(units);
  for (uint32_t t = 0; t != kThreads; ++t) {
    EXPECT_EQ(kGroups - kThreads + t, units[t]);
  }
}

TEST_F(ScanUnitsTest, AnotherThreadOrdersASegmentAfterOneFailed) {
  absl::Notification ordering;
  std::atomic_uint32_t claimed = 0;
  std::vector<std::jthread> threads;
  threads.emplace_back([&] {
    uint32_t unit = 0;
    EXPECT_THROW(Claim(unit,
                       [&](const auto&, auto, auto) {
                         ordering.Notify();
                         absl::SleepFor(absl::Milliseconds(50));
                         throw std::runtime_error{"no keys"};
                       }),
                 std::runtime_error);
  });
  for (uint32_t t = 1; t != kThreads; ++t) {
    threads.emplace_back([&] {
      uint32_t unit = 0;
      ordering.WaitForNotification();
      claimed += Claim(unit, &FallingKeys);
    });
  }
  threads.clear();
  EXPECT_EQ(kThreads - 1, claimed);
}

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

TEST(ScanUnits, ASegmentIsDoneWithTheLastUnitOfAllItsRuns) {
  const auto groups = Groups(5);
  ScanUnits units;
  units.Reserve(3);
  units.Add(0, groups, {.begin = 0, .end = 250}, {}, false, 0);
  units.Add(1, groups, {.begin = 0, .end = 500}, {}, false, 250);
  units.Add(0, groups, {.begin = 250, .end = 500}, {}, false, 750);
  units.Seal(2, 1);
  EXPECT_EQ(6, units.Left(0));
  EXPECT_EQ(5, units.Left(1));

  std::vector<std::array<uint32_t, 2>> done;
  ScanUnits::Range range;
  for (uint32_t run = 0; units.ClaimNext(range, run);) {
    const auto unit = units.At(run, range.next);
    if (units.Finish(unit)) {
      done.push_back({range.next, unit.seg});
    }
  }
  EXPECT_EQ((std::vector<std::array<uint32_t, 2>>{{7, 1}, {10, 0}}), done);
}

void ExpectEachUnitOnce(const auto& claimed, uint32_t units) {
  std::vector<uint32_t> all;
  for (const auto& own : claimed) {
    all.insert(all.end(), own.begin(), own.end());
  }
  absl::c_sort(all);
  std::vector<uint32_t> expected(units);
  std::iota(expected.begin(), expected.end(), 0);
  EXPECT_EQ(expected, all);
}

TEST(ScanUnits, EveryThreadClaimsRisingUnits) {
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
  for (const auto& own : claimed) {
    EXPECT_TRUE(absl::c_is_sorted(own));
  }
  ExpectEachUnitOnce(claimed, units.Size());
}

class ScanUnitsInTwoRounds : public ::testing::Test {
 protected:
  static constexpr uint32_t kSegments = 50;
  static constexpr uint32_t kSegmentUnits = 40;
  static constexpr uint32_t kUnits = kSegments * kSegmentUnits;

  void Plan(uint32_t workers) {
    _units.emplace();
    _units->Reserve(kSegments);
    for (uint32_t seg = 0; seg != kSegments; ++seg) {
      _units->Add(seg, _groups, {.begin = 0, .end = _groups.docs}, {}, false,
                  0);
    }
    _units->Seal(kSegments, workers);
    _units->Slice();
    _units->AllowSecondRound();
  }

  template<typename InMemory>
  std::vector<uint32_t> Read(uint32_t worker, InMemory&& in_memory) {
    std::vector<uint32_t> read;
    ScanUnits::Range range;
    uint32_t run = 0;
    uint32_t finished = 0;
    while (
      _units->Claim(worker, *_units->SlotOf(worker), range, run, finished)) {
      const auto unit = range.next;
      EXPECT_EQ(_units->RunOf(unit), run);
      if (range.second_round ? _units->TakeLeft(unit)
                             : in_memory(unit) || !_units->Leave(unit)) {
        read.push_back(unit);
        ++finished;
      }
    }
    return read;
  }

  template<typename InMemory>
  std::vector<std::vector<uint32_t>> ReadAll(uint32_t workers,
                                             InMemory&& in_memory) {
    Plan(workers);
    std::vector<std::vector<uint32_t>> read(workers);
    {
      std::vector<std::jthread> threads;
      for (uint32_t worker = 0; worker != workers; ++worker) {
        threads.emplace_back(
          [&, worker] { read[worker] = Read(worker, in_memory); });
      }
    }
    EXPECT_TRUE(_units->Done());
    return read;
  }

  SegmentRowGroups _groups = Groups(kSegmentUnits);
  std::optional<ScanUnits> _units;
};

TEST_F(ScanUnitsInTwoRounds, EachUnitIsReadOnce) {
  constexpr uint32_t kScans = 200;
  for (uint32_t scan = 0; scan != kScans; ++scan) {
    const auto read = ReadAll(kThreads, [](uint32_t) {
      thread_local absl::BitGen random;
      return absl::Bernoulli(random, 0.5);
    });
    ExpectEachUnitOnce(read, kUnits);
  }
}

TEST_F(ScanUnitsInTwoRounds, EachUnitIsReadOnceWhenAllOrNoneIsInMemory) {
  for (const bool in_memory : {false, true}) {
    for (const uint32_t workers : {1U, 2U, kThreads}) {
      ExpectEachUnitOnce(ReadAll(workers, [&](uint32_t) { return in_memory; }),
                         kUnits);
    }
  }
}

TEST_F(ScanUnitsInTwoRounds, WhatIsInMemoryIsReadFirst) {
  const auto read =
    ReadAll(1, [](uint32_t unit) { return unit >= kUnits / 2; });
  std::vector<uint32_t> expected(kUnits);
  std::iota(expected.begin(), expected.end(), 0);
  absl::c_rotate(expected, expected.begin() + kUnits / 2);
  EXPECT_EQ(expected, read.front());
}

TEST_F(ScanUnitsInTwoRounds, TheSecondRoundBeginsWhenTheFirstIsClaimed) {
  Plan(2);
  ScanUnits::Range range;
  uint32_t run = 0;
  uint32_t finished = 0;
  ASSERT_TRUE(_units->Claim(0, *_units->SlotOf(0), range, run, finished));
  EXPECT_TRUE(_units->Leave(range.next));
  std::vector<bool> second_round;
  while (_units->Claim(1, *_units->SlotOf(1), range, run, finished)) {
    second_round.push_back(range.second_round);
  }
  std::vector<bool> expected(kUnits - 1, false);
  expected.resize(expected.size() + kUnits, true);
  EXPECT_EQ(expected, second_round);
}

TEST_F(ScanUnitsInTwoRounds, AThreadReadsWhatItLeftItself) {
  Plan(2);
  std::vector<uint32_t> left_by(kUnits);
  std::array<uint32_t, 2> runs{};
  uint32_t finished = 0;
  for (uint32_t i = 0; i != 2 * kUnits; ++i) {
    const auto worker = i % 2;
    ScanUnits::Range range;
    ASSERT_TRUE(_units->Claim(worker, *_units->SlotOf(worker), range,
                              runs[worker], finished));
    ASSERT_EQ(i >= kUnits, range.second_round);
    if (range.second_round) {
      EXPECT_EQ(left_by[range.next], worker);
      EXPECT_TRUE(_units->TakeLeft(range.next));
    } else {
      left_by[range.next] = worker;
      EXPECT_TRUE(_units->Leave(range.next));
    }
  }
}

TEST_F(ScanUnitsInTwoRounds, OneThreadReadsFromDiskWhileOthersCompute) {
  Plan(2);
  EXPECT_TRUE(_units->StartReading());
  EXPECT_FALSE(_units->StartReading());
  _units->StopReading();
  EXPECT_TRUE(_units->StartReading());
}

}  // namespace
}  // namespace sdb::connector
