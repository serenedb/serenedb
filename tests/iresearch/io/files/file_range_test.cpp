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

#include <cstdint>
#include <limits>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_range.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::FileRange;
using duckdb::JoinRanges;

std::vector<std::pair<uint64_t, uint64_t>> Joined(std::vector<FileRange> ranges,
                                                  uint64_t gap) {
  JoinRanges(ranges, gap);
  std::vector<std::pair<uint64_t, uint64_t>> result;
  for (const auto& range : ranges) {
    result.emplace_back(range.offset, range.End());
  }
  return result;
}

using Ranges = std::vector<std::pair<uint64_t, uint64_t>>;

}  // namespace

TEST(FileRangeTest, RangesNearerThanTheGapBecomeOneInAnyOrder) {
  EXPECT_EQ((Ranges{{0, 20}, {50, 70}, {100, 110}}),
            Joined({{100, 10}, {12, 8}, {50, 10}, {0, 10}, {65, 5}}, 5));
  EXPECT_EQ((Ranges{{0, 10}, {11, 20}}), Joined({{11, 9}, {0, 10}}, 0));
  EXPECT_EQ((Ranges{{0, 20}}), Joined({{10, 10}, {0, 10}}, 0));
}

TEST(FileRangeTest, ARangeInsideAnotherAddsNothing) {
  EXPECT_EQ((Ranges{{0, 100}, {200, 210}}),
            Joined({{0, 100}, {10, 20}, {200, 10}, {40, 5}}, 10));
}

TEST(FileRangeTest, TheGapHasNoUpperLimit) {
  constexpr auto kMost = std::numeric_limits<uint64_t>::max();
  EXPECT_EQ((Ranges{{5, 1'000'000}}), Joined({{999'999, 1}, {5, 1}}, kMost));
  EXPECT_TRUE(Joined({}, kMost).empty());
}
