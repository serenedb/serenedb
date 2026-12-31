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

#include "iresearch/utils/encoding/shared_index.hpp"

#include <algorithm>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

#include "iresearch/utils/encoding/number_writer.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

using Random = std::mt19937_64;

constexpr size_t kRows = 20 * kBlockRows + 300;

template<typename U>
void Check(const std::vector<U>& source, Random& gen, size_t least_indexes) {
  Buffer source_bytes{byte_type{1}};
  NumberWriter writer;
  writer.Write<U>({.values = source}, source_bytes);
  const tests::GuardedPart source_part{source_bytes};
  PartCursor in{source_part.Bytes()};
  in.Advance(1);
  const auto indexes = IndexesOf<U>(in, kRows);
  ASSERT_LE(least_indexes, indexes.size());
  for (const auto& index : indexes) {
    ASSERT_LE(index.end, source_bytes.size());
    const auto groups = GroupsOf(source_part.Bytes(), kRows, index);
    ASSERT_EQ(kRows, groups.size());
    std::vector<int64_t> of_group(index.size, -1);
    for (size_t row = 0; row != kRows; ++row) {
      ASSERT_LT(groups[row], index.size);
    }
    for (const double exceptions : {0.0, 0.02}) {
      std::vector<uint32_t> values(kRows);
      std::vector<uint32_t> of(index.size);
      for (auto& value : of) {
        value = static_cast<uint32_t>(gen() % 100000);
      }
      std::bernoulli_distribution other{exceptions};
      for (size_t row = 0; row != kRows; ++row) {
        values[row] =
          other(gen) ? static_cast<uint32_t>(gen()) : of[groups[row]];
      }
      GroupedValues<uint32_t> grouped;
      ASSERT_TRUE(GroupValues<uint32_t>(values, {}, groups, index.size,
                                        Unseen::Repeated, grouped));
      ASSERT_EQ(index.size, grouped.usual.size());
      Buffer bytes{byte_type{2}};
      writer.WriteGrouped<uint32_t>(grouped, index, kRows, false, bytes);
      const tests::GuardedPart part{bytes};
      PartCursor from{part.Bytes(), source_part.Bytes().first(index.end)};
      from.Advance(1);
      const auto numbers = OpenNumbers<uint32_t>(from, kRows);
      ASSERT_TRUE(from.AtEnd());
      std::vector<uint32_t> read(kBlockRows);
      for (size_t block = 0; block != BlocksOf(kRows); ++block) {
        numbers->Read(block, read.data());
        for (size_t i = 0; i != RowsOf(block, kRows); ++i) {
          ASSERT_EQ(values[block * kBlockRows + i], read[i])
            << "row " << block * kBlockRows + i;
        }
      }
      for (int i = 0; i != 200; ++i) {
        const size_t row = gen() % kRows;
        ASSERT_EQ(values[row], numbers->At(row));
      }
    }
  }
}

template<typename U>
std::vector<U> Make(auto&& value_at) {
  std::vector<U> values(kRows);
  for (size_t row = 0; row != kRows; ++row) {
    values[row] = static_cast<U>(value_at(row));
  }
  return values;
}

TEST(SharedIndexTest, RunsOfAnotherColumn) {
  Random gen{24};
  uint64_t value = 0;
  Check(Make<uint64_t>([&](size_t) {
          value = gen() % 40 == 0 ? gen() : value;
          return value;
        }),
        gen, 1);
}

TEST(SharedIndexTest, EntriesOfAnotherColumnsDictionary) {
  Random gen{25};
  std::vector<uint64_t> known(700);
  for (auto& value : known) {
    value = gen();
  }
  Check(Make<uint64_t>([&](size_t) { return known[gen() % known.size()]; }),
        gen, 1);
}

TEST(SharedIndexTest, RunsWhoseValuesHaveADictionary) {
  Random gen{26};
  std::vector<uint64_t> known(300);
  for (auto& value : known) {
    value = gen();
  }
  uint64_t value = known[0];
  Check(Make<uint64_t>([&](size_t) {
          value = gen() % 7 == 0 ? known[gen() % known.size()] : value;
          return value;
        }),
        gen, 1);
}

TEST(SharedIndexTest, TooManyExceptionsAreNoPair) {
  Random gen{27};
  std::vector<uint32_t> groups(kRows);
  std::vector<uint32_t> values(kRows);
  for (size_t row = 0; row != kRows; ++row) {
    groups[row] = static_cast<uint32_t>(row / 100);
    values[row] = static_cast<uint32_t>(gen());
  }
  GroupedValues<uint32_t> grouped;
  EXPECT_FALSE(GroupValues<uint32_t>(values, {}, groups, kRows / 100 + 1,
                                     Unseen::Repeated, grouped));
}

TEST(SharedIndexTest, MissingRowsNeverCountAsExceptions) {
  Random gen{28};
  std::vector<uint32_t> groups(kRows);
  std::vector<uint32_t> values(kRows);
  std::vector<uint8_t> any(kRows);
  for (size_t row = 0; row != kRows; ++row) {
    groups[row] = static_cast<uint32_t>(row % 50);
    any[row] = gen() % 3 == 0 ? 1 : 0;
    values[row] = any[row] != 0 ? static_cast<uint32_t>(gen())
                                : groups[row] * 7;
  }
  GroupedValues<uint32_t> grouped;
  ASSERT_TRUE(GroupValues<uint32_t>(values, any, groups, 50, Unseen::Repeated,
                                    grouped));
  EXPECT_TRUE(grouped.rows.empty());
  for (uint32_t group = 0; group != 50; ++group) {
    EXPECT_EQ(group * 7, grouped.usual[group]);
  }
}

}  // namespace
