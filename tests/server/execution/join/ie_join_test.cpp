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

#include <algorithm>
#include <cstdint>
#include <limits>
#include <random>
#include <vector>

#include "server/execution/join/ie_join_union.hpp"
#include "server/execution/progress_data.hpp"
#include "tests/server/engine_context.hpp"

namespace {

TEST(TaskProgressTest, ATaskCountsByItsWeight) {
  duckdb::TaskProgress progress;
  duckdb::TaskProgressTracker tracker;
  const auto part = [&] {
    const auto now = progress.GetProgress(10);
    return now.done / now.total;
  };
  tracker.Start(2);
  tracker.Finish(progress);
  EXPECT_DOUBLE_EQ(0.2, part());
  tracker.Start(8);
  tracker.Update(progress, 1, 2);
  EXPECT_DOUBLE_EQ(0.6, part());
  tracker.Finish(progress);
  EXPECT_DOUBLE_EQ(1, part());
}

TEST(IEJoinColumnTest, HoldsTheLargestIdsOfBothSidesInMemoryAndInBlocks) {
  constexpr size_t kRows = 200000;
  auto& context = sdb::test::EngineContext();
  std::mt19937_64 rng{61};
  for (const int64_t largest :
       {int64_t{std::numeric_limits<int32_t>::max()},
        int64_t{std::numeric_limits<int32_t>::max()} + 1}) {
    std::vector<int64_t> values{0, 1, -1, 2048, -2048, largest, -largest};
    while (values.size() != kRows) {
      values.push_back(static_cast<int64_t>(rng() % (2 * largest + 1)) -
                       largest);
    }
    for (const bool fits_in_memory : {true, false}) {
      SCOPED_TRACE(testing::Message() << largest << ' ' << fits_in_memory);
      duckdb::IEJoinColumn column;
      column.Initialize(context, kRows, static_cast<duckdb::idx_t>(largest),
                        fits_in_memory);
      duckdb::IEJoinColumn::Cursor low{column};
      duckdb::IEJoinColumn::Cursor high{column};
      for (size_t i = 0; i != kRows / 2; ++i) {
        low.Set(i, values[i]);
        high.Set(kRows / 2 + i, values[kRows / 2 + i]);
      }
      duckdb::IEJoinColumn::Cursor all{column};
      for (size_t i = 0; i != kRows; ++i) {
        ASSERT_EQ(values[i], all[i]) << i;
      }
      for (size_t i = 0; i != 1000; ++i) {
        const size_t row = rng() % kRows;
        ASSERT_EQ(values[row], all[row]) << row;
      }
    }
  }
}

}  // namespace
