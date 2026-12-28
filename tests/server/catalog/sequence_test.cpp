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
#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <thread>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/catalog/sequence.hpp"
#include "tests/server/catalog/objects.hpp"

namespace sdb::catalog {
namespace {

constexpr auto kMost = std::numeric_limits<int64_t>::max();

SequenceDefinition Numbers(int64_t start, int64_t increment, int64_t min,
                           int64_t max) {
  SequenceDefinition definition;
  definition.type = duckdb::LogicalType::BIGINT;
  definition.start = start;
  definition.increment = increment;
  definition.min = min;
  definition.max = max;
  definition.counter = test::Stored(2);
  return definition;
}

Object MakeSequence(const SequenceDefinition& definition) {
  auto sequence = test::MakeObject(test::Stored(1), 0, "s", definition);
  sequence.running =
    std::make_shared<Counter>(definition.counter, StartOf(definition), true);
  return sequence;
}

SequenceRun Take(const Object& sequence, uint64_t count) {
  return sequence.RunningAs<Counter>().Take(sequence, count).run;
}

int ErrorOf(const auto& act) {
  try {
    act();
  } catch (const irs::SqlException& e) {
    return e.error().errcode;
  }
  return 0;
}

TEST(SequenceTest, TheFirstValueIsTheStart) {
  const auto sequence = MakeSequence(Numbers(5, 3, 1, 100));
  auto run = Take(sequence, 1);
  EXPECT_EQ(run.first, 5);
  EXPECT_EQ(run.count, 1);
  run = Take(sequence, 4);
  EXPECT_EQ(run.first, 8);
  EXPECT_EQ(run.count, 4);
  EXPECT_EQ(Take(sequence, 1).first, 20);
}

TEST(SequenceTest, ARunEndsAtTheLimit) {
  const auto sequence = MakeSequence(Numbers(1, 1, 1, 5));
  const auto run = Take(sequence, 10);
  EXPECT_EQ(run.first, 1);
  EXPECT_EQ(run.count, 5);
  EXPECT_EQ(ErrorOf([&] { Take(sequence, 1); }),
            ERRCODE_SEQUENCE_GENERATOR_LIMIT_EXCEEDED);
}

TEST(SequenceTest, ACycleStartsAgainAtTheOtherLimit) {
  auto up = Numbers(4, 1, 2, 5);
  up.cycle = true;
  const auto rising = MakeSequence(up);
  EXPECT_EQ(Take(rising, 10).count, 2);
  EXPECT_EQ(Take(rising, 1).first, 2);
  auto down = Numbers(4, -1, 2, 5);
  down.cycle = true;
  const auto falling = MakeSequence(down);
  const auto run = Take(falling, 10);
  EXPECT_EQ(run.first, 4);
  EXPECT_EQ(run.count, 3);
  EXPECT_EQ(Take(falling, 1).first, 5);
}

TEST(SequenceTest, StepsAreCountedWithoutOverflow) {
  const auto wide = MakeSequence(Numbers(1, kMost, 1, kMost));
  EXPECT_EQ(Take(wide, 10).count, 1);
  EXPECT_NE(ErrorOf([&] { Take(wide, 1); }), 0);
  constexpr auto kLeast = std::numeric_limits<int64_t>::min();
  const auto whole = MakeSequence(Numbers(kLeast, kMost, kLeast, kMost));
  EXPECT_EQ(Take(whole, 10).count, 3);
  EXPECT_NE(ErrorOf([&] { Take(whole, 1); }), 0);
  const auto down = MakeSequence(Numbers(kMost, kLeast, kLeast, kMost));
  EXPECT_EQ(Take(down, 10).count, 2);
}

TEST(SequenceTest, WholeCachesAreTaken) {
  auto definition = Numbers(1, 1, 1, 100);
  definition.cache = 10;
  const auto sequence = MakeSequence(definition);
  EXPECT_EQ(Take(sequence, 1).count, 10);
  EXPECT_EQ(Take(sequence, 11).count, 20);
  EXPECT_EQ(Take(sequence, 1).first, 31);
}

TEST(SequenceTest, ASetValueDecidesTheNextOne) {
  const auto sequence = MakeSequence(Numbers(1, 1, 1, 100));
  auto& counter = sequence.RunningAs<Counter>();
  counter.Set(sequence, {.last = 50, .called = true});
  EXPECT_EQ(Take(sequence, 1).first, 51);
  counter.Set(sequence, {.last = 7});
  EXPECT_EQ(Take(sequence, 1).first, 7);
  EXPECT_EQ(ErrorOf([&] { counter.Set(sequence, {.last = 101}); }),
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
  EXPECT_EQ(Take(sequence, 1).first, 8);
}

TEST(SequenceTest, ThreadsTakeDistinctValues) {
  constexpr size_t kThreads = 8;
  constexpr size_t kTakes = 1'000;
  constexpr uint64_t kCount = 3;
  const auto sequence = MakeSequence(Numbers(1, 1, 1, kMost));
  std::vector<std::vector<int64_t>> taken(kThreads);
  std::vector<std::thread> threads;
  for (auto& values : taken) {
    threads.emplace_back([&] {
      for (size_t i = 0; i != kTakes; ++i) {
        const auto run = Take(sequence, kCount);
        EXPECT_EQ(run.count, kCount);
        for (uint64_t step = 0; step != run.count; ++step) {
          values.push_back(run.first + static_cast<int64_t>(step));
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  std::vector<int64_t> all;
  for (const auto& values : taken) {
    EXPECT_TRUE(absl::c_is_sorted(values));
    all.append_range(values);
  }
  absl::c_sort(all);
  ASSERT_EQ(all.size(), kThreads * kTakes * kCount);
  for (size_t i = 0; i != all.size(); ++i) {
    ASSERT_EQ(all[i], static_cast<int64_t>(i) + 1);
  }
}

}  // namespace
}  // namespace sdb::catalog
