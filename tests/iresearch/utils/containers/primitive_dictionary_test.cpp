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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/primitive_dictionary.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

template<bool kAddToTarget, typename T>
void ExpectBlocksLikeSingleValues(std::span<const T> values,
                                  duckdb::idx_t maximum_size, bool full) {
  using Dictionary = duckdb::PrimitiveDictionary<T>;
  constexpr duckdb::idx_t kTargetCapacity = 1 << 20;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  Dictionary singles{allocator, maximum_size, kTargetCapacity};
  std::vector<uint32_t> expected;
  for (const auto& value : values) {
    expected.push_back(singles.template Insert<kAddToTarget>(value));
  }
  ASSERT_EQ(singles.IsFull(), full);
  for (const size_t piece :
       {size_t{1}, size_t{127}, size_t{128}, size_t{129}, values.size()}) {
    SCOPED_TRACE(piece);
    Dictionary blocks{allocator, maximum_size, kTargetCapacity};
    std::vector<uint32_t> indices(values.size());
    for (size_t at = 0; at < values.size(); at += piece) {
      blocks.template Insert<kAddToTarget>(
        values.subspan(at, std::min(piece, values.size() - at)),
        indices.data() + at);
    }
    EXPECT_EQ(indices, expected);
    EXPECT_EQ(blocks.GetSize(), singles.GetSize());
    EXPECT_EQ(blocks.IsFull(), full);
    for (size_t i = 0; !full && i < values.size(); ++i) {
      ASSERT_EQ(blocks.GetIndex(values[i]), expected[i]) << i;
    }
  }
}

}  // namespace

TEST(PrimitiveDictionaryTest, InsertsBlocksLikeSingleValues) {
  constexpr size_t kValues = 20'000;
  constexpr size_t kDistinct = 5'000;
  std::mt19937_64 random{17};
  std::vector<int64_t> numbers(kValues);
  std::vector<std::string> storage(kValues);
  std::vector<duckdb::string_t> texts;
  for (size_t i = 0; i < kValues; ++i) {
    numbers[i] = static_cast<int64_t>(random() % kDistinct);
    storage[i] = absl::StrCat(
      numbers[i] % 2 == 0 ? "" : "longer than twelve bytes ", numbers[i]);
    texts.emplace_back(storage[i]);
  }
  for (const duckdb::idx_t maximum_size : {kDistinct, kDistinct / 10}) {
    const bool full = maximum_size < kDistinct;
    ExpectBlocksLikeSingleValues<true, int64_t>(numbers, maximum_size, full);
    ExpectBlocksLikeSingleValues<false, duckdb::string_t>(texts, maximum_size,
                                                          full);
  }
}
