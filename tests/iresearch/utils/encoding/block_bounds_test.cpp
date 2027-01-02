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

#include <algorithm>
#include <cstdint>
#include <limits>
#include <random>
#include <vector>

#include "iresearch/utils/encoding/block_bounds.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

template<typename U>
void Check(const std::vector<U>& least, const std::vector<U>& most, U bias) {
  const std::vector<uint64_t> low(least.begin(), least.end());
  const std::vector<uint64_t> high(most.begin(), most.end());
  Buffer bytes;
  WriteBlockBounds(low, high, bytes);
  const tests::GuardedPart part{bytes};
  PartCursor in{part.Bytes()};
  BlockBounds bounds;
  bounds.Open(in, least.size() * kBlockRows);
  ASSERT_TRUE(in.AtEnd());
  for (size_t block = 0; block != least.size(); ++block) {
    const auto [from, to] = bounds.At<U>(block, 0);
    ASSERT_EQ(least[block], from);
    ASSERT_LE(most[block], to);
    ASSERT_GE(uint64_t{static_cast<U>(most[block] - least[block])},
              uint64_t{static_cast<U>(to - from)} / 2);
    const auto moved = bounds.At<U>(block, bias);
    ASSERT_EQ(static_cast<U>(from + bias), moved.least);
    ASSERT_EQ(static_cast<U>(to + bias), moved.most);
  }
}

template<typename U>
void CheckWidths() {
  std::mt19937_64 gen{51};
  constexpr unsigned kBits = std::numeric_limits<U>::digits;
  for (const size_t blocks : {1, 2, 17, 120}) {
    for (unsigned bits = 0; bits <= kBits; ++bits) {
      std::vector<U> least(blocks);
      std::vector<U> most(blocks);
      for (size_t block = 0; block != blocks; ++block) {
        least[block] = static_cast<U>(gen());
        const auto rise = static_cast<U>(bits == 0 ? 0 : gen() >> (64 - bits));
        most[block] = static_cast<U>(
          least[block] +
          std::min(rise, static_cast<U>(std::numeric_limits<U>::max() -
                                        least[block])));
      }
      SCOPED_TRACE(testing::Message() << blocks << " blocks, " << bits);
      ASSERT_NO_FATAL_FAILURE(Check<U>(least, most, static_cast<U>(gen())));
    }
  }
}

TEST(BlockBoundsTest, HoldTheValuesOfEveryBlock) {
  CheckWidths<uint8_t>();
  CheckWidths<uint16_t>();
  CheckWidths<uint32_t>();
  CheckWidths<uint64_t>();
}

TEST(BlockBoundsTest, AreKeptWhereBlocksDifferInTheirRange) {
  EXPECT_TRUE(ExcludeBlocks(std::vector<uint64_t>{0, 100, 200},
                            std::vector<uint64_t>{99, 199, 299}));
  EXPECT_TRUE(ExcludeBlocks(std::vector<uint64_t>{0, 0, 0, 900},
                            std::vector<uint64_t>{9, 9, 1000, 1000}));
  EXPECT_FALSE(ExcludeBlocks(std::vector<uint64_t>{0, 1, 2},
                             std::vector<uint64_t>{1000, 999, 998}));
  EXPECT_TRUE(
    ExcludeBlocks(std::vector<uint64_t>{7, 7}, std::vector<uint64_t>{7, 7}));
}

}  // namespace
