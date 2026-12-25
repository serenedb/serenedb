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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/core_functions/aggregate/sketch_blob.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <iresearch/utils/set_sketch.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "tests_shared.hpp"

namespace {

using irs::SetCollector;
using irs::SetSketch;

constexpr uint8_t kFormat = 1;

std::vector<uint64_t> Hashes(uint64_t first, uint64_t last) {
  std::vector<uint64_t> hashes;
  hashes.reserve(last - first);
  for (auto value = first; value != last; ++value) {
    hashes.push_back(duckdb::Hash<uint64_t>(value));
  }
  return hashes;
}

SetSketch Collect(uint32_t limit, std::span<const uint64_t> hashes) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  SetCollector collector{};
  collector.Initialize(limit);
  collector.Add(hashes.data(), nullptr, hashes.size(), arena);
  SetSketch set;
  collector.Finish(set);
  return set;
}

SetSketch Collect(uint32_t limit, uint64_t first, uint64_t last) {
  return Collect(limit, Hashes(first, last));
}

std::string Bytes(const SetSketch& set) {
  duckdb::SketchWriter writer{kFormat};
  set.Write(writer);
  return std::string{writer.Bytes()};
}

SetSketch Parse(std::string_view bytes) {
  const duckdb::string_t blob{bytes};
  duckdb::SketchReader reader{blob, kFormat};
  SetSketch set;
  set.Read(reader);
  return set;
}

void CheckCount(double expected, double found, double all, uint32_t limit) {
  const auto deviation =
    std::sqrt(std::max(expected, 1.0) * all / static_cast<double>(limit));
  ASSERT_NEAR(expected, found, 5 * deviation);
}

}  // namespace

TEST(set_sketch_test, few_values_are_exact) {
  for (const uint64_t size : {0, 1, 5, 6, 7, 31, 32, 33, 1000, 4096}) {
    const auto set = Collect(4096, 0, size);
    ASSERT_EQ(SetSketch::kEverything, set.Threshold());
    ASSERT_EQ(size, set.Hashes().size());
    ASSERT_EQ(static_cast<double>(size), set.Count());
  }
  const auto left = Collect(4096, 0, 1000);
  const auto right = Collect(4096, 700, 1500);
  SetSketch combined;
  combined.Union(left, right);
  EXPECT_EQ(1500, combined.Count());
  EXPECT_EQ(Bytes(Collect(4096, 0, 1500)), Bytes(combined));
  combined.Intersect(left, right);
  EXPECT_EQ(300, combined.Count());
  EXPECT_EQ(Bytes(Collect(4096, 700, 1000)), Bytes(combined));
  combined.Except(left, right);
  EXPECT_EQ(700, combined.Count());
  EXPECT_EQ(Bytes(Collect(4096, 0, 700)), Bytes(combined));
  EXPECT_DOUBLE_EQ(0.2, *SetSketch::Jaccard(left, right));
}

TEST(set_sketch_test, empty_sets) {
  const SetSketch unused;
  const auto empty = Collect(4096, 0, 0);
  const auto large = Collect(4096, 0, 100'000);
  for (const auto& none : {unused, empty}) {
    EXPECT_EQ(0, none.Count());
    EXPECT_FALSE(SetSketch::Jaccard(none, empty).has_value());
    EXPECT_EQ(0, SetSketch::Jaccard(none, large));
    SetSketch combined;
    combined.Union(none, large);
    EXPECT_EQ(Bytes(large), Bytes(combined));
    combined.Except(large, none);
    EXPECT_EQ(Bytes(large), Bytes(combined));
    combined.Intersect(large, none);
    EXPECT_EQ(0, combined.Count());
    combined.Except(none, large);
    EXPECT_EQ(0, combined.Count());
  }
}

TEST(set_sketch_test, counts_of_many_values_are_close) {
  for (const uint32_t limit : {16U, 100U, 4096U, 1U << 16}) {
    for (const uint64_t size : {5'000, 100'000, 1'000'000}) {
      const auto set = Collect(limit, 0, size);
      ASSERT_LE(set.Hashes().size(), limit);
      ASSERT_NO_FATAL_FAILURE(CheckCount(static_cast<double>(size), set.Count(),
                                         static_cast<double>(size), limit));
    }
  }
}

TEST(set_sketch_test, order_and_parts_do_not_change_a_set) {
  auto hashes = Hashes(0, 50'000);
  const auto repeated = hashes;
  hashes.insert(hashes.end(), repeated.begin(), repeated.begin() + 10'000);
  const auto expected = Bytes(Collect(1000, hashes));
  absl::c_shuffle(hashes, std::mt19937_64{42});
  EXPECT_EQ(expected, Bytes(Collect(1000, hashes)));

  for (const auto take : {false, true}) {
    for (const size_t parts : {2, 7, 1000}) {
      duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
      std::vector<SetCollector> collectors(parts);
      for (size_t i = 0; i != hashes.size(); ++i) {
        auto& collector = collectors[i * i % parts];
        if (collector.Empty()) {
          collector.Initialize(1000);
        }
        collector.Add(hashes[i], arena);
      }
      SetCollector merged{};
      SetCollector united{};
      for (const auto& collector : collectors) {
        SetSketch set;
        collector.Finish(set);
        united.Add(Parse(Bytes(set)), arena);
      }
      for (const auto& collector : collectors) {
        merged.Merge(collector, take, arena);
      }
      SetSketch set;
      merged.Finish(set);
      EXPECT_EQ(expected, Bytes(set));
      united.Finish(set);
      EXPECT_EQ(expected, Bytes(set));
    }
  }
}

TEST(set_sketch_test, rows_select_hashes) {
  const auto hashes = Hashes(0, 10'000);
  std::vector<uint32_t> rows;
  std::vector<uint64_t> selected;
  for (uint32_t row = 0; row < hashes.size(); row += 3) {
    rows.push_back(row);
    selected.push_back(hashes[row]);
  }
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  SetCollector collector{};
  collector.Initialize(100);
  collector.Add(hashes.data(), rows.data(), rows.size(), arena);
  SetSketch set;
  collector.Finish(set);
  EXPECT_EQ(Bytes(Collect(100, selected)), Bytes(set));
}

TEST(set_sketch_test, combined_large_sets_are_close) {
  constexpr uint32_t kLimit = 4096;
  struct Case {
    uint64_t left;
    uint64_t right_first;
    uint64_t right_last;
  };
  for (const auto& [left_last, right_first, right_last] :
       {Case{100'000, 50'000, 150'000}, Case{1'000'000, 990'000, 1'500'000},
        Case{1'000'000, 0, 1000}, Case{200'000, 200'000, 400'000},
        Case{300'000, 100'000, 200'000}}) {
    const auto left = Collect(kLimit, 0, left_last);
    const auto right = Collect(kLimit, right_first, right_last);
    const auto both = static_cast<double>(std::min(left_last, right_last) -
                                          std::min(right_first, left_last));
    const auto all = static_cast<double>(std::max(left_last, right_last));
    SetSketch combined;
    combined.Union(left, right);
    ASSERT_NO_FATAL_FAILURE(CheckCount(all, combined.Count(), all, kLimit));
    combined.Intersect(left, right);
    ASSERT_NO_FATAL_FAILURE(CheckCount(both, combined.Count(), all, kLimit));
    combined.Except(left, right);
    ASSERT_NO_FATAL_FAILURE(CheckCount(static_cast<double>(left_last) - both,
                                       combined.Count(), all, kLimit));
    ASSERT_NEAR(both / all, *SetSketch::Jaccard(left, right),
                5 * std::sqrt(0.25 / kLimit));
  }
}

TEST(set_sketch_test, sets_of_different_sizes_combine) {
  const auto small = Collect(100, 0, 100'000);
  const auto large = Collect(1U << 14, 0, 100'000);
  SetSketch combined;
  combined.Union(small, large);
  EXPECT_EQ(small.Threshold(), combined.Threshold());
  EXPECT_EQ(small.Hashes().size(), combined.Hashes().size());
  combined.Except(small, large);
  EXPECT_EQ(0, combined.Count());
  EXPECT_DOUBLE_EQ(1, *SetSketch::Jaccard(small, large));
}

TEST(set_sketch_test, stored_sets_are_compact_and_restored) {
  for (const uint64_t size : {0, 1, 31, 32, 33, 100, 4096, 1'000'000}) {
    const auto set = Collect(4096, 0, size);
    const auto bytes = Bytes(set);
    const auto restored = Parse(bytes);
    ASSERT_EQ(set.Limit(), restored.Limit());
    ASSERT_EQ(set.Threshold(), restored.Threshold());
    ASSERT_TRUE(absl::c_equal(set.Hashes(), restored.Hashes()));
    ASSERT_LE(bytes.size(), 16 + 8 * set.Hashes().size());
  }
  EXPECT_LT(Bytes(Collect(4096, 0, 1'000'000)).size(), 4096 * 13 / 2);
}

TEST(set_sketch_test, malformed_bytes_are_rejected) {
  const auto bytes = Bytes(Collect(100, 0, 1000));
  for (size_t size = 0; size != bytes.size(); ++size) {
    ASSERT_THROW(Parse(std::string_view{bytes}.substr(0, size)),
                 duckdb::InvalidInputException);
  }
  ASSERT_THROW(Parse(bytes + '\0'), duckdb::InvalidInputException);
  std::mt19937_64 random{42};
  for (size_t i = 0; i != 10'000; ++i) {
    auto damaged = bytes;
    damaged[random() % damaged.size()] = static_cast<char>(random());
    try {
      const auto set = Parse(damaged);
      ASSERT_LE(set.Hashes().size(), set.Limit());
      ASSERT_TRUE(absl::c_is_sorted(set.Hashes()));
    } catch (const duckdb::InvalidInputException&) {
    }
  }
}
