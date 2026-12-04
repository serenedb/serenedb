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

#include <cstddef>
#include <cstdint>
#include <duckdb/common/exception.hpp>
#include <duckdb/storage/table/row_group_reorderer.hpp>
#include <iresearch/utils/memory_arena.hpp>
#include <iresearch/utils/tracked.hpp>
#include <span>
#include <utility>

#include "connector/scan/scan_state.h"
#include "gtest/gtest.h"

namespace sdb::connector {
namespace {

constexpr uint32_t kSegments = 64;
constexpr uint64_t kRowGroups = 32;

SegmentRowGroups Groups() {
  SegmentRowGroups groups;
  groups.row_group_size = 1;
  groups.docs = kRowGroups;
  return groups;
}

TEST(ScanUnitsTest, ClaimPlanIsChargedToItsAccount) {
  irs::MemoryBudget session{irs::MemoryBudget::kUnlimited - 1};
  {
    irs::LocalBudget budget{session};
    irs::MemoryArena arena{budget};
    const auto groups = Groups();
    ScanUnits units{arena};
    units.Reserve(kSegments);
    for (uint32_t seg = 0; seg != kSegments; ++seg) {
      units.AddSegment(seg, groups, {}, false);
    }
    units.Seal(kSegments, 4);
    units.Slice();
    EXPECT_EQ(kSegments * kRowGroups, units.Size());
    EXPECT_NE(0U, session.Used());
  }
  EXPECT_EQ(0U, session.Used());
}

TEST(ScanUnitsTest, ClaimPlanIsRefusedPastItsAccountLimit) {
  irs::MemoryBudget session{1024};
  irs::LocalBudget budget{session};
  irs::MemoryArena arena{budget};
  ScanUnits units{arena};
  EXPECT_THROW(units.Reserve(size_t{kSegments} * 1024),
               duckdb::OutOfMemoryException);
}

TEST(ScanUnitsTest, OrderedClaimChargesScratchToWorkerAndOrderToSession) {
  irs::MemoryBudget session{irs::MemoryBudget::kUnlimited - 1};
  irs::MemoryBudget worker{irs::MemoryBudget::kUnlimited - 1};
  {
    irs::LocalBudget shared{session};
    irs::LocalBudget scratch{worker};
    irs::MemoryArena arena{shared};
    const auto groups = Groups();
    ScanUnits units{arena};
    units.AddSegment(0, groups, {}, false);
    units.Seal(1, 1);
    irs::TrackedVector<duckdb::RowGroupOrderKey> keys{
      irs::TrackedAllocator<>{shared}};
    keys.emplace_back();
    units.Order(std::move(keys));
    const auto planned = session.Used();
    ScanUnits::Range range;
    uint32_t run = 0;
    size_t sorted = 0;
    EXPECT_TRUE(units.ClaimOrdered(
      range, run, irs::TrackedAllocator<>{scratch},
      [&](const duckdb::RowGroupOrderKey&, std::span<const ScanUnit> run_units,
          std::span<duckdb::RowGroupOrderKey>) {
        sorted = run_units.size();
        EXPECT_LE(sorted * sizeof(ScanUnit), worker.Used());
      },
      [](const duckdb::RowGroupOrderKey&) { return false; },
      [](const duckdb::RowGroupOrderKey&) { return false; }));
    EXPECT_EQ(kRowGroups, sorted);
    EXPECT_EQ(range.next + 1, range.end);
    EXPECT_LE(planned + kRowGroups *
                          (sizeof(uint32_t) + sizeof(duckdb::RowGroupOrderKey)),
              session.Used());
  }
  EXPECT_EQ(0U, session.Used());
  EXPECT_EQ(0U, worker.Used());
}

}  // namespace
}  // namespace sdb::connector
