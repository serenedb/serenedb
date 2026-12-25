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
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <iresearch/storage/statistics/distinct_statistics.hpp>
#include <iresearch/utils/distinct_sketch.hpp>
#include <random>
#include <vector>

#include "tests_shared.hpp"

namespace {

using irs::DistinctCounter;
using irs::distinct::Register;
using Registers = std::vector<Register>;

constexpr size_t kSizes[] = {irs::distinct::kSketchRegisters,
                             irs::distinct::kPreciseRegisters};

std::vector<uint64_t> Hashes(size_t first, size_t count) {
  std::vector<uint64_t> hashes(count);
  for (size_t i = 0; i != count; ++i) {
    hashes[i] = duckdb::Hash<uint64_t>(first + i);
  }
  return hashes;
}

std::vector<uint64_t> HashesWithManyZeros() {
  std::vector<uint64_t> hashes{0, ~uint64_t{0}, uint64_t{1} << 63};
  for (uint64_t high = 0; high != 1024; ++high) {
    hashes.push_back(high << 54);
  }
  std::mt19937_64 random{7};
  for (uint32_t zeros = 0; zeros != 64; ++zeros) {
    for (size_t i = 0; i != 16; ++i) {
      hashes.push_back((random() | 1) << zeros);
    }
  }
  return hashes;
}

Registers Build(size_t size, const std::vector<uint64_t>& hashes) {
  Registers registers(size);
  for (const auto hash : hashes) {
    irs::distinct::Insert(registers, hash);
  }
  return registers;
}

void ExpectClose(double expected, double actual, size_t registers) {
  EXPECT_NEAR(expected, actual,
              5 * irs::distinct::StandardError(registers) * expected + 1e-3)
    << registers << " registers";
}

TEST(distinct_sketch_test, estimates_stay_within_the_expected_error) {
  for (const auto size : kSizes) {
    Registers registers(size);
    EXPECT_EQ(0, irs::distinct::Estimate(registers));
    size_t inserted = 0;
    for (const size_t count : {1, 2, 5, 30, 100, 1'000, 30'000, 1'000'000}) {
      const auto hashes = Hashes(inserted, count - inserted);
      irs::distinct::Insert(registers, hashes.data(), hashes.size());
      inserted = count;
      ExpectClose(static_cast<double>(count),
                  irs::distinct::Estimate(registers), size);
      EXPECT_TRUE(irs::distinct::IsValid(registers));
    }
  }
}

TEST(distinct_sketch_test, repeated_values_change_nothing) {
  const auto hashes = Hashes(0, 5'000);
  for (const auto size : kSizes) {
    const auto once = Build(size, hashes);
    auto twice = once;
    irs::distinct::Insert(twice, hashes.data(), hashes.size());
    EXPECT_EQ(once, twice);
  }
}

TEST(distinct_sketch_test, batches_match_single_values) {
  constexpr size_t kBatch = 2048;
  auto hashes = Hashes(0, 200'000);
  const auto rare = HashesWithManyZeros();
  hashes.insert(hashes.end(), rare.begin(), rare.end());
  std::vector<uint32_t> rows(kBatch);
  for (const auto size : kSizes) {
    Registers batched(size);
    Registers selected(size);
    for (size_t first = 0; first < hashes.size(); first += kBatch) {
      const auto count = std::min(kBatch, hashes.size() - first);
      irs::distinct::Insert(batched, hashes.data() + first, count);
      for (size_t i = 0; i != count; ++i) {
        rows[i] = static_cast<uint32_t>(count - 1 - i);
      }
      irs::distinct::Insert(selected, hashes.data() + first, rows.data(),
                            count);
    }
    const auto expected = Build(size, hashes);
    EXPECT_EQ(expected, batched);
    EXPECT_EQ(expected, selected);
  }
}

TEST(distinct_sketch_test, merging_is_a_union) {
  auto left = Hashes(0, 3'000);
  auto right = Hashes(2'000, 40'000);
  const auto rare = HashesWithManyZeros();
  right.insert(right.end(), rare.begin(), rare.end());
  auto both = left;
  both.insert(both.end(), right.begin(), right.end());
  for (const auto size : kSizes) {
    const auto a = Build(size, left);
    const auto b = Build(size, right);
    const auto expected = Build(size, both);
    auto merged = a;
    irs::distinct::Merge(merged, b);
    EXPECT_EQ(expected, merged);
    merged = b;
    irs::distinct::Merge(merged, a);
    EXPECT_EQ(expected, merged);
    irs::distinct::Merge(merged, a);
    EXPECT_EQ(expected, merged);
    Registers empty(size);
    irs::distinct::Merge(empty, a);
    EXPECT_EQ(a, empty);
    irs::distinct::Merge(merged, Registers(size));
    EXPECT_EQ(expected, merged);
  }
}

TEST(distinct_sketch_test, reducing_matches_a_smaller_sketch) {
  auto hashes = HashesWithManyZeros();
  for (const size_t count : {0, 10, 1'000, 100'000}) {
    const auto more = Hashes(hashes.size(), count);
    hashes.insert(hashes.end(), more.begin(), more.end());
    const auto precise = Build(256, hashes);
    for (const size_t size : {256, 128, 64, 1}) {
      EXPECT_EQ(Build(size, hashes), irs::distinct::Reduce(precise, size))
        << size;
    }
  }
}

TEST(distinct_sketch_test, tokens_keep_what_registers_use) {
  auto hashes = HashesWithManyZeros();
  const auto more = Hashes(0, 10'000);
  hashes.insert(hashes.end(), more.begin(), more.end());
  for (const auto hash : hashes) {
    const auto token = irs::distinct::Token(hash);
    ASSERT_TRUE(irs::distinct::IsToken(token));
    ASSERT_EQ(token, irs::distinct::Token(irs::distinct::TokenHash(token)));
    for (const auto size : kSizes) {
      ASSERT_EQ(Build(size, {hash}),
                Build(size, {irs::distinct::TokenHash(token)}));
    }
  }
  EXPECT_FALSE(irs::distinct::IsToken(0));
  EXPECT_FALSE(irs::distinct::IsToken(64));
}

TEST(distinct_sketch_test, rejects_impossible_registers) {
  Registers registers(256);
  EXPECT_TRUE(irs::distinct::IsValid(registers));
  registers[3] = 1;
  EXPECT_FALSE(irs::distinct::IsValid(registers));
  registers[3] = irs::distinct::MaxRank(256) << irs::distinct::kHistoryBits;
  EXPECT_TRUE(irs::distinct::IsValid(registers));
  registers[3] += irs::distinct::kNewest;
  EXPECT_FALSE(irs::distinct::IsValid(registers));
  const Registers full(
    256, (irs::distinct::MaxRank(256) << irs::distinct::kHistoryBits) |
           irs::distinct::kHistory);
  EXPECT_GT(irs::distinct::Estimate(full), 1e18);
}

TEST(distinct_sketch_test, counter_is_exact_for_few_values) {
  duckdb::ArenaAllocator memory{duckdb::Allocator::DefaultAllocator()};
  DistinctCounter counter;
  EXPECT_EQ(0, counter.Estimate());
  const auto hashes = Hashes(0, DistinctCounter::kMaxTokens);
  for (size_t i = 0; i != hashes.size(); ++i) {
    for (size_t j = 0; j <= i; ++j) {
      counter.Insert(hashes[j], memory);
    }
    ASSERT_EQ(static_cast<double>(i + 1), counter.Estimate());
  }
  EXPECT_FALSE(counter.HasRegisters());
}

TEST(distinct_sketch_test, counter_grows_into_registers) {
  duckdb::ArenaAllocator memory{duckdb::Allocator::DefaultAllocator()};
  const auto hashes = Hashes(0, 100'000);
  DistinctCounter counter;
  counter.Insert(hashes.data(), nullptr, hashes.size(), memory);
  ASSERT_TRUE(counter.HasRegisters());
  EXPECT_EQ(Build(DistinctCounter::kRegisters, hashes),
            Registers(counter.Registers().begin(), counter.Registers().end()));
  ExpectClose(1e5, counter.Estimate(), DistinctCounter::kRegisters);
}

TEST(distinct_sketch_test, counters_of_any_size_merge) {
  duckdb::ArenaAllocator memory{duckdb::Allocator::DefaultAllocator()};
  const auto build = [&](size_t first, size_t count) {
    DistinctCounter counter;
    for (const auto hash : Hashes(first, count)) {
      counter.Insert(hash, memory);
    }
    return counter;
  };
  const size_t sizes[] = {0, 1, 3, 4, 12, 13, 48, 49, 5'000};
  for (const auto left : sizes) {
    for (const auto right : sizes) {
      auto merged = build(0, left);
      merged.Merge(build(left, right), memory);
      const auto whole = build(0, left + right);
      EXPECT_EQ(whole.Slots(), merged.Slots()) << left << " + " << right;
      EXPECT_EQ(whole.Estimate(), merged.Estimate()) << left << " + " << right;
    }
  }
}

TEST(distinct_sketch_test, statistics_skip_nulls_and_survive_storage) {
  constexpr duckdb::idx_t kRows = STANDARD_VECTOR_SIZE;
  duckdb::Vector values{duckdb::LogicalType::BIGINT, kRows};
  auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
  for (duckdb::idx_t i = 0; i != kRows; ++i) {
    data[i] = static_cast<int64_t>(i);
    if (i % 2 == 0) {
      duckdb::FlatVector::SetNull(values, i, true);
    }
  }
  duckdb::FlatVector::SetSize(values, kRows);
  duckdb::Vector hashes{duckdb::LogicalType::HASH, kRows};
  for (const auto size : kSizes) {
    duckdb::DistinctStatistics statistics{size};
    statistics.Update(values, kRows, hashes);
    ExpectClose(kRows / 2, irs::distinct::Estimate(statistics.registers), size);

    duckdb::MemoryStream stream;
    duckdb::BinarySerializer::Serialize(statistics, stream);
    stream.Rewind();
    const auto restored =
      duckdb::BinaryDeserializer::Deserialize<duckdb::DistinctStatistics>(
        stream);
    EXPECT_EQ(statistics.registers, restored->registers);
    EXPECT_EQ(statistics.sample_count, restored->sample_count);
    EXPECT_EQ(statistics.total_count, restored->total_count);
    EXPECT_EQ(statistics.GetCount(), restored->GetCount());
  }
}

TEST(distinct_sketch_test, statistics_of_different_sizes_merge) {
  duckdb::DistinctStatistics small{64};
  duckdb::DistinctStatistics precise{256};
  const auto left = Hashes(0, 1'000);
  const auto right = Hashes(500, 2'000);
  small.registers = Build(64, left);
  precise.registers = Build(256, right);
  auto both = left;
  both.insert(both.end(), right.begin(), right.end());
  const auto expected = Build(64, both);
  auto merged = small;
  merged.Merge(precise);
  EXPECT_EQ(expected, merged.registers);
  merged = precise;
  merged.Merge(small);
  EXPECT_EQ(expected, merged.registers);
}

}  // namespace
