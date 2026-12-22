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

#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/execution/ie_join_union.hpp>
#include <limits>
#include <vector>

namespace {

TEST(IEJoinColumnTest, HoldsTheLargestIdsOfBothSides) {
  for (const int64_t largest :
       {int64_t{std::numeric_limits<int32_t>::max()},
        int64_t{std::numeric_limits<int32_t>::max()} + 1}) {
    SCOPED_TRACE(largest);
    const std::vector<int64_t> values{0, 1, -1, 2048, -2048, largest, -largest};
    duckdb::IEJoinColumn column;
    column.Initialize(duckdb::Allocator::DefaultAllocator(), values.size(),
                      static_cast<duckdb::idx_t>(largest));
    for (size_t i = 0; i != values.size(); ++i) {
      column.Set(i, values[i]);
    }
    for (size_t i = 0; i != values.size(); ++i) {
      EXPECT_EQ(values[i], column[i]);
    }
  }
}

}  // namespace
