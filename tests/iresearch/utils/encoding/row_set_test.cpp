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
#include <utility>
#include <vector>

#include "iresearch/utils/encoding/row_set.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

void CheckWindows(const RowSet& set, const std::vector<bool>& plain) {
  for (size_t block = 0; block != BlocksOf(plain.size()); ++block) {
    const auto place = set.Locate(block);
    const size_t size = RowsOf(block, plain.size());
    size_t before = 0;
    for (size_t first = 0; first != size; ++first) {
      for (const size_t most : {1, 9, 64}) {
        const size_t count = std::min(most, size - first);
        uint64_t members = 0;
        for (size_t i = 0; i != count; ++i) {
          members |= uint64_t{plain[block * kBlockRows + first + i]} << i;
        }
        const auto window = set.From(block, place, first, count);
        ASSERT_EQ(members, window.members) << count << " from " << first;
        ASSERT_EQ(before, window.before) << count << " from " << first;
      }
      before += plain[block * kBlockRows + first] ? 1 : 0;
    }
  }
}

void CheckPicks(const Buffer& bytes, const std::vector<bool>& plain) {
  const tests::GuardedPart part{bytes};
  PartCursor in{part.Bytes()};
  RowSetWalk set;
  set.Open(in, plain.size());
  std::mt19937 gen{3};
  for (size_t block = 0; block != BlocksOf(plain.size()); ++block) {
    const size_t size = RowsOf(block, plain.size());
    std::vector<size_t> ranks(size + 1);
    for (size_t i = 0; i != size; ++i) {
      ranks[i + 1] = ranks[i] + (plain[block * kBlockRows + i] ? 1 : 0);
    }
    for (const size_t step : {1, 2, 9, 70, 300}) {
      for (const size_t most : {1, 3, 32, 128}) {
        std::vector<uint16_t> rows;
        for (size_t row = gen() % size; row < size && rows.size() != most;
             row += 1 + gen() % step) {
          rows.push_back(static_cast<uint16_t>(row));
        }
        if (gen() % 3 == 0) {
          rows.push_back(rows[gen() % rows.size()]);
          std::shuffle(rows.begin(), rows.end(), gen);
        }
        std::vector<std::pair<size_t, size_t>> expected;
        for (size_t i = 0; i != rows.size(); ++i) {
          if (plain[block * kBlockRows + rows[i]]) {
            expected.emplace_back(i, ranks[rows[i]]);
          }
        }
        std::vector<std::pair<size_t, size_t>> found;
        set.FindMembers(block, rows, [&](size_t i, size_t rank) {
          found.emplace_back(i, rank);
        });
        ASSERT_EQ(expected, found) << most << " rows, steps up to " << step;
      }
    }
  }
}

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
  ASSERT_EQ(rank, set.Rank(rows));
  CheckWindows(set, plain);
  CheckPicks(bytes, plain);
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
