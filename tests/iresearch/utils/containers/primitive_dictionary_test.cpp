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

#include <absl/hash/stable_hash.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "iresearch/types/float_bits.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/interval_exact.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/primitive_dictionary.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using FloatBits = duckdb::FloatBits<double>;

// Both zeros and every NaN are values of their own here
FloatBits FloatOf(int64_t number) {
  constexpr auto kSign = uint64_t{1} << 63;
  constexpr auto kNaN =
    std::bit_cast<uint64_t>(std::numeric_limits<double>::quiet_NaN());
  switch (number) {
    case 0:
      return {0};
    case 1:
      return {kSign};
    case 2:
      return {kNaN};
    case 3:
      return {kNaN | kSign};
    case 4:
      return {kNaN + 1};
    default:
      return std::bit_cast<FloatBits>(static_cast<double>(number));
  }
}

duckdb::interval_exact_t OfOneLength(int32_t days) {
  return {{.months = 0,
           .days = days,
           .micros = -days * duckdb::Interval::MICROS_PER_DAY}};
}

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
    std::vector<uint32_t> indices;
    for (size_t at = 0; at < values.size(); at += piece) {
      blocks.template Insert<kAddToTarget>(
        values.subspan(at, std::min(piece, values.size() - at)),
        [&](uint32_t index) { indices.push_back(index); });
    }
    EXPECT_EQ(indices, expected);
    EXPECT_EQ(blocks.GetSize(), singles.GetSize());
    EXPECT_EQ(blocks.IsFull(), full);
    if (full) {
      continue;
    }
    for (size_t i = 0; i < values.size(); ++i) {
      ASSERT_EQ(blocks.GetIndex(values[i]), expected[i]) << i;
    }
    indices.clear();
    for (size_t at = 0; at < values.size(); at += piece) {
      blocks.GetIndices(values.subspan(at, std::min(piece, values.size() - at)),
                        [&](uint32_t index) { indices.push_back(index); });
    }
    EXPECT_EQ(indices, expected);
  }
}

}  // namespace

TEST(PrimitiveDictionaryTest, InsertsBlocksLikeSingleValues) {
  constexpr size_t kValues = 20'000;
  constexpr size_t kDistinct = 5'000;
  std::mt19937_64 random{17};
  std::vector<int64_t> numbers(kValues);
  std::vector<FloatBits> floats(kValues);
  std::vector<duckdb::hugeint_t> large(kValues);
  std::vector<duckdb::interval_exact_t> intervals(kValues);
  std::vector<std::string> storage(kValues);
  std::vector<duckdb::string_t> texts;
  for (size_t i = 0; i < kValues; ++i) {
    numbers[i] = static_cast<int64_t>(random() % kDistinct);
    floats[i] = FloatOf(numbers[i]);
    large[i] = duckdb::hugeint_t{numbers[i], 0};
    intervals[i] = OfOneLength(static_cast<int32_t>(numbers[i]));
    storage[i] = absl::StrCat(
      numbers[i] % 2 == 0 ? "" : "longer than twelve bytes ", numbers[i]);
    texts.emplace_back(storage[i]);
  }
  for (const duckdb::idx_t maximum_size : {kDistinct, kDistinct / 10}) {
    const bool full = maximum_size < kDistinct;
    ExpectBlocksLikeSingleValues<true, int64_t>(numbers, maximum_size, full);
    ExpectBlocksLikeSingleValues<true, FloatBits>(floats, maximum_size, full);
    ExpectBlocksLikeSingleValues<true, duckdb::hugeint_t>(large, maximum_size,
                                                          full);
    ExpectBlocksLikeSingleValues<true, duckdb::interval_exact_t>(
      intervals, maximum_size, full);
    ExpectBlocksLikeSingleValues<false, duckdb::string_t>(texts, maximum_size,
                                                          full);
  }
}

TEST(PrimitiveDictionaryTest, IntervalsOfOneLengthHaveDifferentHashes) {
  irs::containers::FlatHashSet<uint64_t> hashes;
  for (int32_t days = 0; days < 1000; ++days) {
    const auto interval = OfOneLength(days);
    EXPECT_EQ(interval.TotalMicros(), OfOneLength(0).TotalMicros());
    EXPECT_TRUE(hashes.insert(absl::StableHash(interval)).second) << days;
  }
}
