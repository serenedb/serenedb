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

#include <absl/synchronization/notification.h>
#include <absl/time/clock.h>

#include <span>
#include <stdexcept>
#include <thread>

#include "connector/scan/scan_state.h"
#include "gtest/gtest.h"

namespace sdb::connector {
namespace {

duckdb::RowGroupOrderKey Key(int64_t value) {
  return duckdb::RowGroupOrderKeys::Get(duckdb::Value::BIGINT(value),
                                        duckdb::OrderType::ASCENDING,
                                        duckdb::OrderByNullType::NULLS_LAST);
}

class OneSegment {
 public:
  OneSegment() {
    _groups.row_group_size = 1;
    _groups.docs = 4;
    _units.AddSegment(0, _groups, {}, false);
    _units.Seal(1, 2);
    _units.Order({Key(0)});
  }

  template<typename KeysOf>
  bool Claim(ScanUnits::Range& range, KeysOf&& keys_of) {
    uint32_t run = 0;
    return _units.ClaimOrdered(
      range, run, keys_of,
      [](const duckdb::RowGroupOrderKey&) { return false; },
      [](const duckdb::RowGroupOrderKey&) { return false; });
  }

 private:
  SegmentRowGroups _groups;
  ScanUnits _units;
};

TEST(scan_units, a_claim_waits_for_the_segment_being_sorted) {
  OneSegment segment;
  absl::Notification sorting;
  const auto keys_of = [&](const duckdb::RowGroupOrderKey&,
                           std::span<const ScanUnit> run,
                           std::span<duckdb::RowGroupOrderKey> keys) {
    sorting.Notify();
    absl::SleepFor(absl::Milliseconds(100));
    for (size_t i = 0; i != run.size(); ++i) {
      keys[i] = Key(static_cast<int64_t>(i));
    }
  };
  ScanUnits::Range first;
  bool first_claimed = false;
  std::thread sorter([&] { first_claimed = segment.Claim(first, keys_of); });
  sorting.WaitForNotification();
  ScanUnits::Range second;
  const bool second_claimed = segment.Claim(second, keys_of);
  sorter.join();
  EXPECT_TRUE(first_claimed);
  EXPECT_TRUE(second_claimed);
  EXPECT_NE(first.next, second.next);
}

TEST(scan_units, a_claim_stops_waiting_when_sorting_fails) {
  OneSegment segment;
  absl::Notification sorting;
  const auto keys_of = [&](const duckdb::RowGroupOrderKey&,
                           std::span<const ScanUnit>,
                           std::span<duckdb::RowGroupOrderKey>) {
    sorting.Notify();
    absl::SleepFor(absl::Milliseconds(100));
    throw std::runtime_error("keys");
  };
  std::thread sorter([&] {
    ScanUnits::Range range;
    EXPECT_THROW(segment.Claim(range, keys_of), std::runtime_error);
  });
  sorting.WaitForNotification();
  ScanUnits::Range range;
  EXPECT_FALSE(segment.Claim(range, keys_of));
  sorter.join();
}

}  // namespace
}  // namespace sdb::connector
