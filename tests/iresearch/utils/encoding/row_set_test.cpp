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
#include <array>
#include <cstdint>
#include <random>
#include <vector>

#include "iresearch/utils/encoding/row_set.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

void Check(const std::vector<uint32_t>& members, size_t rows) {
  Buffer bytes;
  WriteRowSet(members, rows, bytes);
  ASSERT_EQ(bytes.size(), RowSetBytes(members, rows));
  const tests::GuardedPart part{bytes};
  PartCursor in{part.Bytes()};
  RowSet set;
  set.Open(in, rows);
  ASSERT_TRUE(in.AtEnd());
  ASSERT_EQ(rows, set.Rows());
  tests::OpenOtherRows(rows, [&](size_t other) {
    PartCursor damaged{part.Bytes()};
    RowSet{}.Open(damaged, other);
  });
  ASSERT_EQ(members.size(), set.Size());
  std::vector<bool> plain(rows);
  for (const uint32_t row : members) {
    plain[row] = true;
  }
  size_t before = 0;
  auto next = set.Locate(0);
  for (size_t block = 0; block != BlocksOf(rows); ++block) {
    const auto place = set.Locate(block);
    ASSERT_EQ(before, place.before);
    ASSERT_EQ(next.before, place.before);
    ASSERT_EQ(next.count, place.count);
    ASSERT_EQ(next.data, place.data);
    std::array<uint64_t, kMaskWords> mask;
    set.Mask(block, place, mask.data());
    std::array<uint16_t, kListRoom> listed;
    ASSERT_EQ(place.count, set.List(block, place, listed.data()));
    size_t at = 0;
    for (size_t i = 0; i != RowsOf(block, rows); ++i) {
      const bool member = plain[block * kBlockRows + i];
      ASSERT_EQ(member, (mask[i / 64] >> i % 64 & 1) != 0)
        << "row " << i << " of block " << block;
      if (member) {
        ASSERT_EQ(i, listed[at++]);
      }
    }
    ASSERT_EQ(place.count, at);
    before += place.count;
    if (block + 1 != BlocksOf(rows)) {
      next = set.Next(block, place);
    }
  }
  size_t rank = 0;
  for (size_t row = 0; row != rows; ++row) {
    ASSERT_EQ(rank, set.Rank(row)) << "row " << row;
    ASSERT_EQ(plain[row], set.Contains(row)) << "row " << row;
    rank += plain[row] ? 1 : 0;
  }
}

TEST(RowSetTest, EveryDensityComesBack) {
  std::mt19937 gen{5};
  for (const size_t rows : {size_t{1}, size_t{63}, size_t{1000}, size_t{1024},
                            size_t{1025}, size_t{9000}, size_t{33333}}) {
    for (const double share :
         {0.0, 0.0005, 0.01, 0.1, 0.3, 0.5, 0.7, 0.95, 0.999, 1.0}) {
      SCOPED_TRACE(testing::Message() << rows << " rows, share " << share);
      std::bernoulli_distribution member{share};
      std::vector<uint32_t> members;
      for (uint32_t row = 0; row != rows; ++row) {
        if (member(gen)) {
          members.push_back(row);
        }
      }
      ASSERT_NO_FATAL_FAILURE(Check(members, rows));
    }
  }
}

TEST(RowSetTest, BlocksOfDifferentDensityFollowEachOther) {
  std::mt19937 gen{6};
  std::vector<uint32_t> members;
  constexpr size_t kRows = 40 * kBlockRows + 17;
  for (uint32_t row = 0; row != kRows; ++row) {
    const auto block = row / kBlockRows;
    const bool member = block % 5 == 0   ? false
                        : block % 5 == 1 ? true
                        : block % 5 == 2 ? gen() % 200 == 0
                        : block % 5 == 3 ? gen() % 200 != 0
                                         : gen() % 2 == 0;
    if (member) {
      members.push_back(row);
    }
  }
  Check(members, kRows);
}

TEST(RowSetTest, ASingleRowAtEveryPlaceOfABlock) {
  for (uint32_t row = 0; row < kBlockRows; row += 13) {
    SCOPED_TRACE(testing::Message() << "row " << row);
    ASSERT_NO_FATAL_FAILURE(Check({row}, kBlockRows));
    ASSERT_NO_FATAL_FAILURE(Check({row}, 3 * kBlockRows));
  }
}

}  // namespace
