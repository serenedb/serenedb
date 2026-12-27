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
#include <absl/synchronization/notification.h>
#include <absl/time/clock.h>

#include <atomic>
#include <cstdint>
#include <iresearch/common/enums/order_type.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/storage/table/row_group_reorderer.hpp>
#include <span>
#include <stdexcept>
#include <thread>
#include <vector>

#include "connector/scan/scan_state.hpp"
#include "gtest/gtest.h"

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
    _units.AddSegment(0, _groups, {}, false);
    _units.Seal(1, kThreads);
    _units.Order({Key(0)});
  }

  template<typename KeysOf>
  bool Claim(uint32_t& unit, KeysOf&& keys_of) {
    ScanUnits::Range range;
    uint32_t run = 0;
    const bool claimed = _units.ClaimOrdered(
      range, run, keys_of,
      [](const duckdb::RowGroupOrderKey&) { return false; },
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

TEST_F(ScanUnitsTest, ThreadsDontWaitForASegmentThatCantBeOrdered) {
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
  EXPECT_EQ(0, claimed);
}

}  // namespace
}  // namespace sdb::connector
