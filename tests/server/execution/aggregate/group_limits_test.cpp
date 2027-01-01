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
#include <absl/base/internal/endian.h>
#include <absl/hash/stable_hash.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/published.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/aggregate/group_limits.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/object.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/planner/operator/group_limit.hpp"
#include "tests/server/engine_context.hpp"

namespace {

using duckdb::FlatVector;
using duckdb::LogicalType;
using Rng = std::mt19937_64;

void OnThreads(size_t threads, const auto& work) {
  std::vector<std::thread> workers;
  for (size_t i = 0; i != threads; ++i) {
    workers.emplace_back([&, i] { work(i); });
  }
  absl::c_for_each(workers, [](std::thread& worker) { worker.join(); });
}

template<typename T>
void VisitChunks(const std::vector<T>& rows, size_t worker, size_t workers,
                 const auto& visit) {
  for (size_t begin = worker * STANDARD_VECTOR_SIZE; begin < rows.size();
       begin += workers * STANDARD_VECTOR_SIZE) {
    visit(std::span{rows}.subspan(
      begin, std::min<size_t>(rows.size() - begin, STANDARD_VECTOR_SIZE)));
  }
}

std::vector<duckdb::hash_t> RandomRows(size_t count, size_t distinct,
                                       Rng& rng) {
  std::vector<duckdb::hash_t> groups(distinct);
  absl::c_generate(groups, [&] { return rng(); });
  std::vector<duckdb::hash_t> rows(count);
  absl::c_generate(rows, [&] { return groups[rng() % distinct]; });
  return rows;
}

template<typename T>
std::vector<T> Joined(const std::vector<std::vector<T>>& parts) {
  std::vector<T> all;
  for (const auto& part : parts) {
    all.insert(all.end(), part.begin(), part.end());
  }
  absl::c_sort(all);
  return all;
}

template<typename T>
std::vector<T> Distinct(std::vector<T> values) {
  absl::c_sort(values);
  values.erase(std::ranges::unique(values).begin(), values.end());
  return values;
}

TEST(SlotLimitTest, ReachesTheKeysOfTheFirstGroupsInOrder) {
  constexpr size_t kThreads = 4;
  constexpr int32_t kLeast = -20;
  Rng rng{5};
  for (size_t round = 0; round != 400; ++round) {
    const size_t bits = 1 + rng() % 12;
    const size_t shift = rng() % 4;
    const size_t above = rng() % 3;
    const size_t slots = size_t{1} << (above + bits + shift);
    const bool falls = rng() % 2 != 0;
    const bool nulls_first = rng() % 2 != 0;
    const size_t limit = 1 + rng() % std::max<size_t>(slots / 2, 1);
    SCOPED_TRACE(absl::StrCat(bits, " bits, ", shift, " below, ", above,
                              " above, limit ", limit, falls ? ", falling" : "",
                              nulls_first ? ", nulls first" : ""));
    const auto filter = std::make_shared<duckdb::DynamicFilterData>(
      falls ? duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO
            : duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO,
      LogicalType::INTEGER);
    irs::SlotLimit slot_limit{
      slots,
      limit,
      {.shift = shift,
       .bits = bits,
       .least = duckdb::Value::INTEGER(kLeast),
       .order = {falls ? duckdb::OrderType::DESCENDING
                       : duckdb::OrderType::ASCENDING,
                 nulls_first ? duckdb::OrderByNullType::NULLS_FIRST
                             : duckdb::OrderByNullType::NULLS_LAST}},
      filter};
    std::vector<duckdb::sel_t> rows(rng() % 3 * slots + rng() % 100);
    absl::c_generate(rows, [&] { return rng() % slots; });
    OnThreads(kThreads, [&](size_t thread) {
      VisitChunks(
        rows, thread, kThreads,
        [&](std::span<const duckdb::sel_t> chunk) { slot_limit.Add(chunk); });
    });
    slot_limit.Tighten();

    const auto key_of = [&](size_t slot) -> std::optional<int32_t> {
      const size_t key = (slot >> shift) % (size_t{1} << bits);
      if (key == 0) {
        return std::nullopt;
      }
      return kLeast + static_cast<int32_t>(key) - 1;
    };
    const auto comes_first = [&](std::optional<int32_t> lhs,
                                 std::optional<int32_t> rhs) {
      if (!lhs || !rhs) {
        return nulls_first ? !lhs && rhs : lhs && !rhs;
      }
      return falls ? *lhs > *rhs : *lhs < *rhs;
    };
    std::vector<std::optional<int32_t>> keys;
    for (const duckdb::sel_t slot : Distinct(rows)) {
      keys.push_back(key_of(slot));
    }
    absl::c_sort(keys, comes_first);
    const bool is_reached = keys.size() >= limit;
    for (size_t slot = 0; slot != slots; ++slot) {
      ASSERT_EQ(!is_reached || !comes_first(keys[limit - 1], key_of(slot)),
                slot_limit.Reaches(slot))
        << slot;
    }
    irs::Published<duckdb::Value>::Reader bound;
    bound.Refresh(filter->Constant());
    if (!is_reached) {
      ASSERT_FALSE(bound);
    } else if (const auto last = keys[limit - 1]) {
      const size_t worst = falls ? 1 : (size_t{1} << bits) - 1;
      ASSERT_EQ(comes_first(last, key_of(nulls_first ? worst << shift : 0)),
                static_cast<bool>(bound));
      if (bound) {
        ASSERT_EQ(*last, bound->GetValue<int32_t>());
      }
    }
  }
}

TEST(CountedGroupsTest,
     AGroupRefusedWhileAnotherThreadAddsIsKnownToThatThread) {
  using Answer = irs::LimitedGroups::Answer;
  irs::CountedGroups groups{duckdb::Allocator::DefaultAllocator(), 1};
  groups.Prepare();
  ASSERT_TRUE(groups.StartAdding());
  ASSERT_TRUE(groups.StartAdding());
  EXPECT_EQ(Answer::Added, groups.Add(1, true));
  groups.StopAdding(1);
  EXPECT_FALSE(groups.StartAdding());
  EXPECT_EQ(Answer::Known, groups.Add(1, false));
  EXPECT_FALSE(groups.IsFinal());
  EXPECT_EQ(Answer::Refused, groups.Add(2, false));
  EXPECT_EQ(Answer::Known, groups.Add(2, true));
  groups.StopAdding(0);
  EXPECT_TRUE(groups.IsFinal());
  EXPECT_EQ(1, groups.Size());
  for (int thread = 0; thread != 2; ++thread) {
    EXPECT_EQ(Answer::Refused, groups.Add(3, false));
  }
}

TEST(LimitedGroupsTest, AddedGroupsAreKnownToAllThreads) {
  constexpr size_t kThreads = 8;
  constexpr size_t kGroups = 20000;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  Rng rng{47};
  std::vector<duckdb::hash_t> hashes(2 * kGroups);
  absl::c_generate(hashes, std::ref(rng));
  const auto added = std::span{hashes}.first(kGroups);
  const auto check = [&](auto& groups) {
    OnThreads(kThreads, [&](size_t worker) {
      groups.Prepare();
      ASSERT_TRUE(groups.StartAdding());
      size_t count = 0;
      for (size_t i = worker; i < kGroups; ++i) {
        count +=
          groups.Add(added[i], true) == irs::LimitedGroups::Answer::Added;
        ASSERT_TRUE(groups.Knows(added[i]));
      }
      groups.StopAdding(count);
    });
    EXPECT_TRUE(absl::c_all_of(
      added, [&](duckdb::hash_t hash) { return groups.Knows(hash); }));
    EXPECT_GT(kGroups / 8, absl::c_count_if(std::span{hashes}.last(kGroups),
                                            [&](duckdb::hash_t hash) {
                                              return groups.Knows(hash);
                                            }));
  };
  irs::CountedGroups counted{allocator, 2 * kGroups};
  check(counted);
  irs::SharedGroups shared{allocator, 2 * kGroups, kThreads};
  check(shared);
}

TEST(DistinctEstimateTest, RareValuesAreEstimatedBesideFrequentOnes) {
  constexpr size_t kFrequent = 5;
  constexpr double kMost = 1'000'000;
  Rng rng{48};
  const auto estimate = [&](size_t rare, size_t rows_per_rare) {
    std::unordered_set<uint64_t> seen;
    irs::DistinctSeen half;
    for (size_t draws = 1;; ++draws) {
      seen.insert(rng() % rows_per_rare == 0 ? kFrequent + rng() % rare
                                             : rng() % kFrequent);
      if (half.draws == 0 && seen.size() >= 10'000) {
        half = {static_cast<double>(seen.size()), static_cast<double>(draws)};
      }
      if (seen.size() == 20'000) {
        return irs::RareValues(half, {20'000, static_cast<double>(draws)},
                               kMost);
      }
    }
  };
  for (const size_t rows_per_rare : {1, 10}) {
    SCOPED_TRACE(rows_per_rare);
    EXPECT_NEAR(21'000, estimate(21'000, rows_per_rare), 1'000);
    EXPECT_NEAR(40'000, estimate(40'000, rows_per_rare), 4'000);
    EXPECT_LE(400'000, estimate(5'000'000, rows_per_rare));
  }
  EXPECT_LE(0.99 * kMost,
            irs::RareValues({10'000, 50'000}, {20'000, 100'000}, kMost));
}

TEST(DistinctEstimateTest, LooksAtTheSameTableAgreeOnceFrequentValuesRepeat) {
  constexpr double kMost = 1'000'000;
  Rng rng{49};
  const auto estimates = [&](auto next, std::vector<size_t> sizes) {
    std::unordered_set<uint64_t> values;
    irs::DistinctLooks looks;
    irs::DistinctSeen seen;
    std::vector<double> found;
    for (const size_t size : sizes) {
      while (values.size() < size) {
        for (size_t row = 0; row != STANDARD_VECTOR_SIZE; ++row) {
          values.insert(next());
        }
        seen.distinct = static_cast<double>(values.size());
        seen.draws += STANDARD_VECTOR_SIZE;
        looks.Note(seen);
      }
      found.push_back(looks.RareValues(seen, kMost));
    }
    return found;
  };
  for (const size_t groups : {30'000, 60'000, 200'000}) {
    SCOPED_TRACE(groups);
    const auto found = estimates([&] { return rng() % groups; }, {20'000});
    EXPECT_NEAR(found[0], groups, 0.15 * static_cast<double>(groups));
  }
  const auto half_frequent =
    estimates([&] { return rng() % 2 == 0 ? rng() % 5'000 : rng() % 150'000; },
              {20'000, 80'000});
  EXPECT_LT(half_frequent[0], 100'000);
  EXPECT_NEAR(half_frequent[1], 150'000, 15'000);
  const auto all_new =
    estimates([i = uint64_t{0}]() mutable { return i++ / 3; }, {20'000});
  EXPECT_LE(0.99 * kMost, all_new[0]);
}

TEST(DistinctEstimateTest, OnlyALongTailFindsMoreAndMoreValues) {
  constexpr double kMost = 1 << 21;
  Rng rng{50};
  const auto finds_more = [&](auto next) {
    irs::DifferentKeys values;
    values.Start(20'000 + STANDARD_VECTOR_SIZE);
    irs::DistinctLooks looks;
    irs::DistinctSeen seen;
    while (values.Count() < 20'000) {
      for (size_t row = 0; row != STANDARD_VECTOR_SIZE; ++row) {
        values.Add(next());
      }
      seen.distinct = static_cast<double>(values.Count());
      seen.draws += STANDARD_VECTOR_SIZE;
      looks.Note(seen);
    }
    return looks.FindsMoreAndMore(seen, kMost);
  };
  for (const size_t groups : {25'000, 40'000, 60'000}) {
    SCOPED_TRACE(groups);
    EXPECT_FALSE(finds_more([&] { return rng() % groups; }));
  }
  for (const double groups : {2e6, 1e7, 1e9}) {
    SCOPED_TRACE(groups);
    EXPECT_TRUE(finds_more([&] {
      const double part = static_cast<double>(rng() % (1 << 30)) / (1 << 30);
      return static_cast<uint64_t>(std::pow(groups, part));
    }));
  }
}

TEST(DistinctEstimateTest, DifferentKeysAreCountedOnce) {
  Rng rng{51};
  irs::DifferentKeys keys;
  for (const size_t values : {1, 2, 100, 3000}) {
    for (const size_t shift : {0, 32, 52}) {
      SCOPED_TRACE(absl::StrCat(values, " values, shifted by ", shift));
      std::unordered_set<uint64_t> expected;
      keys.Start(STANDARD_VECTOR_SIZE);
      for (size_t row = 0; row != STANDARD_VECTOR_SIZE; ++row) {
        const uint64_t key = rng() % values << shift;
        keys.Add(key);
        expected.insert(key);
      }
      EXPECT_EQ(expected.size(), keys.Count());
    }
  }
}

TEST(DistinctEstimateTest, PairsTellTheNumberOfValuesInAnyOrder) {
  constexpr size_t kRows = 1'000'000;
  constexpr size_t kDraws = 1024;
  enum class Order {
    Together,
    InTurn,
    AtRandom,
  };
  for (const size_t values : {100, 1000, 10'000}) {
    for (const auto order : {Order::Together, Order::InTurn, Order::AtRandom}) {
      std::vector<uint64_t> keys(kDraws);
      for (size_t draw = 0; draw < kDraws; ++draw) {
        const auto row = irs::RandomPlace(draw, kRows);
        switch (order) {
          case Order::Together:
            keys[draw] = row / (kRows / values);
            break;
          case Order::InTurn:
            keys[draw] = row % values;
            break;
          case Order::AtRandom:
            keys[draw] = irs::RandomPlace(kDraws + row, values);
            break;
        }
      }
      absl::c_sort(keys);
      const auto estimate = irs::ValuesForPairs(keys, kRows);
      EXPECT_GT(3 * estimate, 2 * values) << static_cast<int>(order);
      EXPECT_LT(2 * estimate, 3 * values) << static_cast<int>(order);
    }
  }
}

TEST(DistinctEstimateTest, WithoutPairsEveryRowMayDiffer) {
  std::vector<uint64_t> keys(1024);
  absl::c_iota(keys, 0);
  EXPECT_EQ(irs::ValuesForPairs(keys, 5'000'000), 5'000'000);
}

TEST(DistinctEstimateTest, UnevenValuesAreManyMoreThanTheirRepeatsTell) {
  constexpr double kGrowth = 2000;
  const auto values_of = [&](const irs::TimesDrawn& seen) {
    return (seen.once + 2 * seen.twice) * kGrowth /
           irs::DrawsPerRareValue(seen, kGrowth);
  };
  EXPECT_NEAR(20'000, values_of({3350, 340, 25}), 2'000);
  EXPECT_NEAR(1'000'000, values_of({14'140, 100, 0}), 25'000);
  EXPECT_NEAR(1'000'000, values_of({14'140, 100, 2}), 25'000);
  EXPECT_GT(values_of({2250, 150, 48}), 400'000);
  EXPECT_LT(values_of({2250, 150, 48}), 4'000'000);
  double last = 0;
  for (const double thrice : {25, 30, 40, 60, 90, 140}) {
    SCOPED_TRACE(thrice);
    const double values = values_of({1500, 150, thrice});
    EXPECT_GE(values, last);
    EXPECT_LE(values, 1800 * kGrowth);
    last = values;
  }
  EXPECT_EQ(1, irs::DrawsPerRareValue({5000, 0, 0}, kGrowth));
  EXPECT_NEAR(1, irs::DrawsPerRareValue({5000, 0, 9}, kGrowth), 0.01);
}

TEST(DistinctEstimateTest, RowsWithinABoundThatTightensWithEveryNewValue) {
  constexpr size_t kValues = 4000;
  Rng rng{77};
  for (const size_t rows_per_value : {1, 4, 20}) {
    std::vector<size_t> rows(kValues * rows_per_value);
    absl::c_generate(rows, [i = size_t{0}]() mutable { return i++ % kValues; });
    absl::c_shuffle(rows, rng);
    for (const double part : {0.05, 0.3, 0.7, 1.0}) {
      SCOPED_TRACE(absl::StrCat(part, " of the values, rows ", rows_per_value));
      const auto kept = static_cast<size_t>(part * kValues);
      std::set<size_t> first;
      size_t within = 0;
      for (const size_t value : rows) {
        if (first.size() == kept && value > *first.rbegin()) {
          continue;
        }
        ++within;
        first.insert(value);
        if (first.size() > kept) {
          first.erase(std::prev(first.end()));
        }
      }
      EXPECT_NEAR(
        static_cast<double>(within) / static_cast<double>(rows.size()),
        irs::PartWithinBound(part, static_cast<double>(rows_per_value)), 0.02);
    }
  }
}

using Range = irs::KnownRanges::Answer;

TEST(KnownRangesTest, OnlyRangesWithoutCommonKeysAreTaken) {
  irs::KnownRanges ranges;
  EXPECT_EQ(ranges.Take("d", "g", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("d", "g", std::nullopt), Range::Overlaps);
  EXPECT_EQ(ranges.Take("a", "da", std::nullopt), Range::Overlaps);
  EXPECT_EQ(ranges.Take("e", "f", std::nullopt), Range::Overlaps);
  EXPECT_EQ(ranges.Take("fz", "z", std::nullopt), Range::Overlaps);
  EXPECT_EQ(ranges.Take("a", "z", std::nullopt), Range::Overlaps);
  EXPECT_EQ(ranges.Take("g", "h", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("b", "d", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("c", "ca", std::nullopt), Range::Overlaps);
  EXPECT_EQ(ranges.Take("k", "m", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("h", "k", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("m", "n", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("a", "b", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("lz", "mz", std::nullopt), Range::Overlaps);
  ranges.Reset();
  EXPECT_EQ(ranges.Take("a", "z", std::nullopt), Range::Taken);
}

TEST(KnownRangesTest, RangesBehindTheBoundAreForgotten) {
  irs::KnownRanges ranges;
  const std::string bound = "k";
  EXPECT_EQ(ranges.Take("a", "c", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("j", "l", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("m", "o", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("p", "r", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("b", "n", bound), Range::Overlaps);
  EXPECT_EQ(ranges.Take("m", "z", std::nullopt), Range::Taken);
  EXPECT_EQ(ranges.Take("k", "ka", bound), Range::Overlaps);
  EXPECT_EQ(ranges.Take("a", "b", bound), Range::Overlaps);
}

TEST(KnownRangesTest, ThreadsThatFindTheRangesBusyLoseNothing) {
  constexpr size_t kThreads = 8;
  constexpr size_t kRanges = 1000;
  const auto key = [](size_t i) { return absl::StrCat(1000000 + i); };
  irs::KnownRanges ranges;
  OnThreads(kThreads, [&](size_t thread) {
    for (size_t i = thread * kRanges; i < (thread + 1) * kRanges; ++i) {
      auto answer = Range::Busy;
      while (answer == Range::Busy) {
        answer = ranges.Take(key(i), key(i + 1), std::nullopt);
      }
      EXPECT_EQ(answer, Range::Taken);
    }
  });
  for (size_t i = 0; i < kThreads * kRanges; ++i) {
    EXPECT_EQ(ranges.Take(key(i), key(i + 1), std::nullopt), Range::Overlaps);
  }
}

TEST(GroupSampleTest, TellsWhenThreadsHaveSeenEnoughGroups) {
  constexpr size_t kThreads = 8;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  Rng rng{15};
  for (const size_t limit : {1, 200, 5000, 1000000}) {
    for (const double part : {0.5, 1.0, 3.0}) {
      SCOPED_TRACE(absl::StrCat("limit ", limit, ", part ", part));
      const auto distinct = std::max<size_t>(
        static_cast<size_t>(part * static_cast<double>(limit)), 1);
      std::vector<duckdb::hash_t> groups(distinct);
      absl::c_generate(groups, [&] { return rng(); });
      irs::GroupSample sample{allocator, limit};
      EXPECT_FALSE(sample.HasAll());
      OnThreads(kThreads, [&](size_t) {
        for (size_t begin = 0; begin < distinct; begin += 1000) {
          sample.Add(std::span{groups}.subspan(
            begin, std::min<size_t>(distinct - begin, 1000)));
        }
      });
      EXPECT_EQ(distinct >= limit, sample.HasAll());
    }
  }
}

void SetKeys(duckdb::DataChunk& chunk, std::span<const int64_t> keys) {
  chunk.Reset();
  absl::c_copy(keys, FlatVector::GetDataMutable<int64_t>(chunk.data[0]));
  chunk.SetChildCardinality(keys.size());
}

std::vector<int64_t> GroupsOf(duckdb::GroupedAggregateHashTable& table,
                              duckdb::DataChunk& chunk) {
  std::vector<int64_t> groups;
  duckdb::AggregateHTScanState scan;
  table.InitializeScan(scan);
  chunk.Reset();
  while (table.ScanGroups(scan, chunk)) {
    const auto* const data = FlatVector::GetData<int64_t>(chunk.data[0]);
    groups.insert(groups.end(), data, data + chunk.size());
    chunk.Reset();
  }
  return groups;
}

TEST(FoundGroupsTest, ThreadsStopWhenTheyHaveTheLimitTogether) {
  constexpr size_t kRows = 400000;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  Rng rng{14};
  for (const size_t distinct : {3, 700, 100000}) {
    std::vector<int64_t> keys(kRows);
    absl::c_generate(keys,
                     [&] { return static_cast<int64_t>(rng() % distinct); });
    const size_t groups_in_rows = Distinct(keys).size();
    for (const size_t limit : {1, 10, 1500, 30000}) {
      for (const size_t threads : {1, 6}) {
        SCOPED_TRACE(absl::StrCat("groups ", distinct, ", limit ", limit,
                                  ", threads ", threads));
        irs::CountedGroups shared{duckdb::Allocator::DefaultAllocator(), limit};
        std::vector<std::vector<int64_t>> found(threads);
        OnThreads(threads, [&](size_t worker) {
          duckdb::GroupedAggregateHashTable table{context, allocator, types};
          irs::FoundGroups groups{shared, threads};
          duckdb::DataChunk chunk;
          chunk.Initialize(allocator, types);
          VisitChunks(keys, worker, threads, [&](auto rows) {
            if (shared.IsOpen()) {
              SetKeys(chunk, rows);
              groups.AddTo(table, chunk);
            }
          });
          found[worker] = GroupsOf(table, chunk);
        });
        const auto all = Joined(found);
        EXPECT_GE(Distinct(all).size(), std::min(limit, groups_in_rows));
        EXPECT_EQ(limit > groups_in_rows, shared.IsOpen());
        if (distinct > 3 * limit) {
          const size_t rows_at_once =
            std::clamp<size_t>(limit / threads, 64, STANDARD_VECTOR_SIZE);
          const double needed_rows = irs::DrawsForDistinct(limit, distinct);
          EXPECT_LE(all.size(), 1.1 * needed_rows + threads * rows_at_once);
        }
      }
    }
  }
}

std::vector<int64_t> ValuesOf(const duckdb::TupleDataCollection& groups,
                              irs::TrackedVector<duckdb::data_ptr_t> rows,
                              size_t column) {
  const auto& all = *FlatVector::IncrementalSelectionVector();
  std::vector<int64_t> values;
  for (size_t begin = 0; begin < rows.size(); begin += STANDARD_VECTOR_SIZE) {
    const size_t count =
      std::min<size_t>(rows.size() - begin, STANDARD_VECTOR_SIZE);
    duckdb::Vector locations{LogicalType::POINTER,
                             duckdb::data_ptr_cast(&rows[begin]), count};
    duckdb::Vector some{LogicalType::BIGINT};
    groups.Gather(locations, all, count, column, some, all, nullptr);
    const auto* const data = FlatVector::GetData<int64_t>(some);
    values.insert(values.end(), data, data + count);
  }
  return values;
}

struct Kept {
  std::vector<int64_t> groups;
  std::string bound;
};

Kept KeptGroups(const std::vector<int64_t>& keys, size_t limit, size_t threads,
                size_t tables, size_t chunks_until_cleared,
                bool looks_up = true) {
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  duckdb::GroupLimit group_limit;
  group_limit.limit = limit;
  group_limit.AddColumn(0, duckdb::OrderType::ASCENDING,
                        duckdb::OrderByNullType::NULLS_LAST);
  irs::GroupBound bound{allocator, types, group_limit};
  std::vector<std::vector<int64_t>> kept(tables);
  const auto fill_table = [&](size_t worker) {
    duckdb::GroupedAggregateHashTable table{
      context,
      allocator,
      types,
      {},
      std::vector<duckdb::AggregateObject>{},
      duckdb::GroupedAggregateHashTable::GetCapacityForCount(
        8 * STANDARD_VECTOR_SIZE)};
    if (!looks_up) {
      table.SkipLookups();
    }
    irs::GroupsInBound in_bound{allocator, bound};
    irs::BoundedGroups groups{allocator, bound, threads};
    duckdb::DataChunk chunk;
    chunk.Initialize(allocator, types);
    duckdb::DataChunk payload;
    size_t chunks = 0;
    VisitChunks(keys, worker, tables, [&](auto rows) {
      SetKeys(chunk, rows);
      if (in_bound.Select(chunk, payload) != 0 &&
          groups.CountAhead(table, in_bound, chunk, payload) != 0) {
        groups.AddTo(table, in_bound, {});
      }
      if (++chunks == chunks_until_cleared) {
        groups.ForgetTable(table);
        table.Abandon();
        chunks = 0;
      }
    });
    if (bound.Contains(groups.Finish(table))) {
      kept[worker] = ValuesOf(*table.GetPartitionedData().GetPartitions()[0],
                              groups.RowsInBound(table), 0);
    }
  };
  if (threads == 1) {
    for (size_t i = 0; i != tables; ++i) {
      fill_table(i);
    }
  } else {
    OnThreads(tables, fill_table);
  }
  const auto last = bound.boundary.Key().Newest();
  return {.groups = Joined(kept), .bound = last ? *last : std::string{}};
}

TEST(FoundGroupsTest, AThreadThatFirstMeetsWhatOthersKnowStillReachesTheLimit) {
  constexpr size_t kLimit = 20000;
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  irs::CountedGroups found{allocator, kLimit};
  const auto add = [&](irs::FoundGroups& groups,
                       duckdb::GroupedAggregateHashTable& table, int64_t begin,
                       int64_t end) {
    while (begin < end && found.IsOpen()) {
      std::vector<int64_t> keys(
        std::min<size_t>(end - begin, STANDARD_VECTOR_SIZE));
      absl::c_iota(keys, begin);
      begin += static_cast<int64_t>(keys.size());
      duckdb::DataChunk chunk;
      chunk.Initialize(allocator, types);
      SetKeys(chunk, keys);
      groups.AddTo(table, chunk);
    }
  };
  duckdb::GroupedAggregateHashTable first_table{context, allocator, types};
  irs::FoundGroups first{found, 2};
  add(first, first_table, 0, 8000);
  duckdb::GroupedAggregateHashTable second_table{context, allocator, types};
  irs::FoundGroups second{found, 2};
  add(second, second_table, 0, 8000);
  ASSERT_TRUE(found.IsOpen());
  EXPECT_LE(found.Size(), 8000);
  EXPECT_GE(found.Size(), 7800);
  add(second, second_table, 8000, 100000);
  EXPECT_FALSE(found.IsOpen());
  EXPECT_LE(second_table.Count(), kLimit + STANDARD_VECTOR_SIZE);
}

TEST(FoundGroupsTest, AThreadWithTheWholeLimitStopsAll) {
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  for (const size_t limit : {10, 1000, 65536, 100000}) {
    SCOPED_TRACE(limit);
    irs::CountedGroups found{allocator, limit};
    irs::FoundGroups groups{found, 1};
    duckdb::GroupedAggregateHashTable table{context, allocator, types};
    std::vector<int64_t> keys(limit);
    absl::c_iota(keys, 0);
    VisitChunks(keys, 0, 1, [&](auto rows) {
      EXPECT_TRUE(found.IsOpen());
      duckdb::DataChunk chunk;
      chunk.Initialize(allocator, types);
      SetKeys(chunk, rows);
      groups.AddTo(table, chunk);
    });
    EXPECT_EQ(limit, table.Count());
    EXPECT_FALSE(found.IsOpen());
  }
}

duckdb::AggregateObject CountOfRows() {
  return {duckdb::BoundAggregateFunction{duckdb::CountStarFun::GetFunction()},
          nullptr,
          0,
          sizeof(int64_t),
          duckdb::AggregateType::NON_DISTINCT,
          duckdb::PhysicalType::INT64};
}

TEST(AggregateHashTableTest, TheSmallestTableForACountHoldsThatMany) {
  using Table = duckdb::GroupedAggregateHashTable;
  for (duckdb::idx_t count = Table::InitialCapacity(); count != 1 << 20;
       ++count) {
    const auto capacity = Table::GetCapacityForCount(count);
    ASSERT_LE(count, Table::ResizeThreshold(capacity));
    ASSERT_GT(count, Table::ResizeThreshold(capacity / 2));
  }
}

TEST(AggregateHashTableTest, SlotsStayFreeWhileTheyFitTheCache) {
  using Table = duckdb::GroupedAggregateHashTable;
  constexpr duckdb::idx_t kCachedBytes = duckdb::idx_t{32} << 20;
  for (const duckdb::idx_t count :
       {5'000, 60'000, 170'000, 340'000, 690'000, 5'000'000}) {
    SCOPED_TRACE(count);
    const auto least = Table::GetCapacityForCount(count);
    const auto capacity = Table::GetRoomyCapacity(count, kCachedBytes);
    EXPECT_LE(count, Table::RoomyThreshold(capacity, kCachedBytes));
    EXPECT_GE(capacity, least);
    EXPECT_TRUE(capacity == least ||
                capacity * sizeof(duckdb::ht_entry_t) <= kCachedBytes / 4);
    EXPECT_EQ(least, Table::GetRoomyCapacity(count, 0));
  }
  EXPECT_LT(Table::GetCapacityForCount(170'000),
            Table::GetRoomyCapacity(170'000, kCachedBytes));
}

TEST(AggregateHashTableTest, MoreKeptRowsThanFitMakeTheTableGrow) {
  using Table = duckdb::GroupedAggregateHashTable;
  constexpr duckdb::idx_t kCapacity = 4 * STANDARD_VECTOR_SIZE;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  for (const size_t kept :
       {size_t{Table::ResizeThreshold(kCapacity)},
        size_t{Table::ResizeThreshold(kCapacity)} + 1, size_t{kCapacity} + 1}) {
    SCOPED_TRACE(kept);
    Table table{context, allocator, types, std::vector<LogicalType>{},
                std::vector{CountOfRows()}};
    std::vector<int64_t> keys(kept);
    absl::c_iota(keys, int64_t{0});
    const auto add_keys = [&] {
      VisitChunks(keys, 0, 1, [&](auto rows) {
        duckdb::DataChunk chunk;
        chunk.Initialize(allocator, types);
        SetKeys(chunk, rows);
        duckdb::DataChunk payload;
        table.AddChunk(chunk, payload, {0});
      });
    };
    add_keys();
    const auto rows = table.AllRows();
    table.KeepRows(rows.data(), rows.size(), kCapacity);
    EXPECT_EQ(kept, table.Count());
    EXPECT_LE(kept, table.ResizeThreshold());
    EXPECT_EQ(
      kept <= Table::ResizeThreshold(kCapacity) ? kCapacity : 2 * kCapacity,
      table.Capacity());
    add_keys();
    EXPECT_EQ(kept, table.Count());
  }
}

struct DestroyedStates final : duckdb::FunctionData {
  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<DestroyedStates>(*this);
  }
  bool Equals(const duckdb::FunctionData& other) const final {
    return this == &other;
  }

  std::vector<duckdb::data_ptr_t> addresses;
};

DestroyedStates& RecordDestroyedStates(duckdb::AggregateObject& aggregate) {
  auto data = std::make_unique<DestroyedStates>();
  auto& destroyed = *data;
  aggregate.bind_data_wrapper =
    std::make_shared<duckdb::FunctionDataWrapper>(std::move(data));
  aggregate.function.SetStateDestructorCallback(
    [](duckdb::Vector& states, duckdb::AggregateInputData& input,
       duckdb::idx_t count) {
      const auto addresses = states.Values<duckdb::data_ptr_t>();
      auto& destroyed = irs::utils::downCast<DestroyedStates>(*input.bind_data);
      for (duckdb::idx_t i = 0; i != count; ++i) {
        destroyed.addresses.push_back(addresses[i].GetValueUnsafe());
      }
    });
  return destroyed;
}

TEST(AggregateHashTableTest, RowsGivenAwayAreFreedAndDestroyedOnce) {
  constexpr size_t kChunks = 24;
  constexpr size_t kRows = kChunks * STANDARD_VECTOR_SIZE;
  constexpr size_t kLength = 1000;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT,
                                       LogicalType::VARCHAR};
  const auto used = [] { return duckdb::BufferPool::Get().Root().Used(); };
  auto counted = CountOfRows();
  auto& destroyed = RecordDestroyedStates(counted);
  for (const size_t given_before_failure : {kRows, kRows / 3}) {
    SCOPED_TRACE(given_before_failure);
    destroyed.addresses.clear();
    duckdb::GroupedAggregateHashTable table{context, allocator, types,
                                            std::vector<LogicalType>{},
                                            std::vector{counted}};
    for (size_t begin = 0; begin != kRows; begin += STANDARD_VECTOR_SIZE) {
      duckdb::DataChunk chunk;
      chunk.Initialize(allocator, types);
      for (size_t row = 0; row != STANDARD_VECTOR_SIZE; ++row) {
        chunk.data[0].SetValue(
          row, duckdb::Value::BIGINT(static_cast<int64_t>(begin + row)));
        chunk.data[1].SetValue(row, duckdb::Value{std::string(kLength, 'x')});
      }
      chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
      duckdb::DataChunk payload;
      table.AddChunk(chunk, payload, {0});
    }
    const size_t full = used();
    size_t used_at_half = full;
    std::vector<int64_t> given;
    const auto give = [&] {
      table.GiveRows([&](const duckdb::TupleDataCollection& groups,
                         duckdb::Vector& rows, size_t count) {
        if (given.size() >= given_before_failure) {
          throw std::runtime_error{"enough"};
        }
        const auto* const locations =
          FlatVector::GetData<duckdb::data_ptr_t>(rows);
        const auto numbers = ValuesOf(
          groups,
          irs::TrackedVector<duckdb::data_ptr_t>(locations, locations + count),
          0);
        given.insert(given.end(), numbers.begin(), numbers.end());
        if (2 * given.size() == kRows) {
          used_at_half = used();
        }
      });
    };
    if (given_before_failure == kRows) {
      give();
      absl::c_sort(given);
      std::vector<int64_t> all(kRows);
      absl::c_iota(all, int64_t{0});
      EXPECT_EQ(all, given);
      EXPECT_LT(used_at_half + kRows * kLength / 3, full);
    } else {
      EXPECT_THROW(give(), std::runtime_error);
    }
    EXPECT_EQ(kRows, destroyed.addresses.size());
  }
}

TEST(AggregateHashTableTest, StatesAreDestroyedOnceAfterAConstantGroupFails) {
  constexpr size_t kGroups = 100;
  constexpr size_t kRows = 2;
  constexpr size_t kFailingRows = 3;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  auto failing = CountOfRows();
  failing.function.SetStateClusterUpdateCallback(nullptr);
  failing.function.SetStateUpdateCallback(
    [](duckdb::Vector[], duckdb::AggregateInputData&, duckdb::idx_t,
       duckdb::Vector&, duckdb::idx_t count) {
      if (count == kFailingRows) {
        throw std::runtime_error{"enough"};
      }
    });
  const auto& destroyed = RecordDestroyedStates(failing);
  {
    duckdb::GroupedAggregateHashTable table{context, allocator, types,
                                            std::vector<LogicalType>{},
                                            std::vector{failing}};
    const auto add_group = [&](size_t group, size_t rows) {
      duckdb::DataChunk chunk;
      chunk.InitializeEmpty(types);
      chunk.data[0].Reference(
        duckdb::Value::BIGINT(static_cast<int64_t>(group)),
        duckdb::count_t{rows});
      chunk.SetChildCardinality(rows);
      duckdb::DataChunk payload;
      table.AddChunk(chunk, payload, {0});
    };
    for (size_t group = 1; group != kGroups; ++group) {
      add_group(group, kRows);
    }
    EXPECT_THROW(add_group(kGroups, kFailingRows), std::runtime_error);
  }
  EXPECT_EQ(kGroups, destroyed.addresses.size());
  EXPECT_EQ(kGroups, Distinct(destroyed.addresses).size());
}

TEST(AggregateHashTableTest, EntriesOfADictionaryFindTheirGroupsAfterTheyMove) {
  constexpr size_t kEntries = 100;
  constexpr size_t kRows = 1000;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  duckdb::GroupedAggregateHashTable table{context, allocator, types,
                                          std::vector<LogicalType>{},
                                          std::vector{CountOfRows()}};
  const auto dictionary = duckdb::DictionaryVector::CreateReusableDictionary(
    LogicalType::BIGINT, kEntries);
  duckdb::SelectionVector sel{kRows};
  for (size_t i = 0; i != kRows; ++i) {
    FlatVector::GetDataMutable<int64_t>(dictionary->data)[i % kEntries] =
      static_cast<int64_t>(i % kEntries);
    sel.set_index(i, i % kEntries);
  }
  const auto add_rows = [&] {
    duckdb::DataChunk chunk;
    chunk.InitializeEmpty(types);
    chunk.data[0].Dictionary(dictionary, sel, kRows);
    chunk.SetChildCardinality(kRows);
    duckdb::DataChunk payload;
    table.AddChunk(chunk, payload, {0});
  };
  add_rows();
  table.SetRadixBits(3);
  table.Repartition(duckdb::TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
  table.Resize(table.Capacity());
  add_rows();
  EXPECT_EQ(kEntries, table.Count());
  const auto count_offset = table.GetLayout().GetAggrOffset();
  for (const auto* const row : table.AllRows()) {
    ASSERT_EQ(2 * kRows / kEntries, duckdb::Load<int64_t>(row + count_offset));
  }
}

TEST(FirstGroupsTest, EveryRowOfAtLeastAsManyGroupsAsTheLimitIsKept) {
  constexpr size_t kThreads = 6;
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  Rng rng{10};
  struct Case {
    size_t distinct;
    bool is_skewed;
    size_t most_neighbours;
  };
  for (const auto& [distinct, is_skewed, most_neighbours] :
       {Case{3, false, 1}, Case{700, false, 1}, Case{20000, false, 1},
        Case{20000, true, 1}, Case{700, false, 9}, Case{20000, false, 30},
        Case{20000, true, 5}}) {
    std::vector<int64_t> keys(200000);
    std::vector<size_t> sizes(distinct);
    size_t last = 0;
    size_t neighbours = 0;
    for (auto& key : keys) {
      if (neighbours == 0) {
        const size_t next = (last + 1 + rng() % (distinct - 1)) % distinct;
        const size_t frequent = distinct - 1 - rng() % 3;
        last =
          is_skewed && frequent != last && rng() % 10 != 0 ? frequent : next;
        neighbours = 1 + rng() % most_neighbours;
      }
      --neighbours;
      key = static_cast<int64_t>(last);
      ++sizes[last];
    }
    for (const auto& [limit, expected_rows] :
         std::vector<std::pair<size_t, size_t>>{{1, 0},
                                                {10, 200000},
                                                {1500, 0},
                                                {1500, 200000},
                                                {1500, 20000},
                                                {30000, 200000}}) {
      SCOPED_TRACE(absl::StrCat("groups ", distinct, ", limit ", limit,
                                ", expected rows ", expected_rows,
                                is_skewed ? ", most rows in three" : "",
                                ", up to ", most_neighbours, " neighbours"));
      irs::SharedGroups shared{allocator, limit, kThreads};
      std::vector<std::unique_ptr<duckdb::GroupedAggregateHashTable>> tables(
        kThreads);
      OnThreads(kThreads, [&](size_t worker) {
        tables[worker] = std::make_unique<duckdb::GroupedAggregateHashTable>(
          context, allocator, types, std::vector<LogicalType>{},
          std::vector{CountOfRows()});
        if (worker % 2 == 0) {
          tables[worker]->SkipLookups();
        }
        irs::FirstGroups groups{shared, kThreads, expected_rows};
        duckdb::DataChunk chunk;
        chunk.Initialize(allocator, types);
        duckdb::DataChunk payload;
        VisitChunks(keys, worker, kThreads, [&](auto rows) {
          SetKeys(chunk, rows);
          groups.AddTo(*tables[worker], chunk, payload, {0});
        });
      });
      std::vector<size_t> found(distinct);
      for (const auto& table : tables) {
        auto rows = table->AllRows();
        if (shared.IsFinal()) {
          duckdb::SelectionVector sel{1};
          std::erase_if(rows, [&](duckdb::data_ptr_t row) {
            const std::array hash{table->HashOf(row)};
            return shared.SelectKnown(hash, sel) == 0;
          });
        }
        const auto found_keys =
          ValuesOf(*table->GetPartitionedData().GetPartitions()[0], rows, 0);
        const auto count_offset = table->GetLayout().GetAggrOffset();
        for (size_t i = 0; i < rows.size(); ++i) {
          found[found_keys[i]] += duckdb::Load<int64_t>(rows[i] + count_offset);
        }
      }
      const size_t occurring = distinct - absl::c_count(sizes, 0);
      const size_t groups = distinct - absl::c_count(found, 0);
      EXPECT_GE(groups, std::min(limit, occurring));
      EXPECT_LE(groups,
                shared.IsFinal() ? limit + limit / 100 + 1000 : occurring);
      for (size_t key = 0; key != distinct; ++key) {
        if (found[key] != 0) {
          ASSERT_EQ(sizes[key], found[key]);
        }
      }
    }
  }
}

TEST(FirstGroupsTest, GroupsAreNotSharedWhereFewRowsAreOfNewGroups) {
  constexpr size_t kLimit = 1500;
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  struct Case {
    size_t distinct;
    size_t expected_rows;
    size_t threads;
    bool shares;
  };
  for (const auto& [distinct, expected_rows, threads, shares] :
       {Case{700, 0, 1, true}, Case{700, 200000, 1, true},
        Case{700, 20000, 1, false}, Case{20000, 20000, 1, true},
        Case{20000, 5000, 1, true}, Case{20000, 3000, 1, false},
        Case{20000, 20000, 4, true}, Case{20000, 5000, 4, false}}) {
    SCOPED_TRACE(absl::StrCat("groups ", distinct, ", expected rows ",
                              expected_rows, ", threads ", threads));
    irs::SharedGroups shared{allocator, kLimit, threads};
    duckdb::GroupedAggregateHashTable table{context, allocator, types};
    irs::FirstGroups groups{shared, threads, expected_rows};
    Rng rng{20};
    std::vector<int64_t> keys(4 * STANDARD_VECTOR_SIZE);
    absl::c_generate(keys,
                     [&] { return static_cast<int64_t>(rng() % distinct); });
    duckdb::DataChunk chunk;
    chunk.Initialize(allocator, types);
    duckdb::DataChunk payload;
    VisitChunks(keys, 0, 1, [&](auto rows) {
      SetKeys(chunk, rows);
      groups.AddTo(table, chunk, payload, {});
    });
    EXPECT_EQ(shares, groups.Shares());
    EXPECT_GE(table.Count(), std::min(kLimit, Distinct(keys).size()));
    if (!shares) {
      EXPECT_EQ(Distinct(keys).size(), table.Count());
    }
  }
}

TEST(FirstGroupsTest, AThreadThatJoinsLateSharesTheGroupsItHas) {
  constexpr size_t kLimit = 1500;
  constexpr int64_t kGroupsBefore = 1000;
  constexpr int64_t kGroups = 100000;
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  irs::SharedGroups shared{allocator, kLimit, 2};
  duckdb::GroupedAggregateHashTable table{context, allocator, types};
  duckdb::DataChunk chunk;
  chunk.Initialize(allocator, types);
  duckdb::DataChunk payload;
  const auto visit = [&](int64_t begin, int64_t end, const auto& add) {
    std::vector<int64_t> keys(end - begin);
    absl::c_iota(keys, begin);
    VisitChunks(keys, 0, 1, [&](auto rows) {
      SetKeys(chunk, rows);
      add();
    });
  };
  visit(0, kGroupsBefore, [&] { table.AddChunk(chunk, payload, {}); });
  const auto before = table.AllRows();
  ASSERT_EQ(kGroupsBefore, before.size());

  irs::FirstGroups groups{shared, 2, 0};
  groups.ShareRowsOf(table);
  EXPECT_EQ(kGroupsBefore, shared.Size());
  EXPECT_EQ(kGroupsBefore, groups.OfferedRows());
  EXPECT_TRUE(table.NewRows().empty());

  visit(0, kGroups, [&] { groups.AddTo(table, chunk, payload, {}); });
  ASSERT_TRUE(shared.IsFinal());
  EXPECT_LT(table.Count(), kGroups / 10);
  for (const auto* const row : before) {
    EXPECT_TRUE(shared.Knows(table.HashOf(row)));
  }
}

TEST(FirstGroupsTest, ManyGroupsBehindRowsOfOneGroupAreLimited) {
  constexpr size_t kLimit = 3000;
  constexpr size_t kRowsOfOne = 100000;
  constexpr size_t kRows = 1000000;
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  std::vector<int64_t> keys(kRows);
  std::iota(keys.begin() + kRowsOfOne, keys.end(), int64_t{1});
  for (const size_t expected_rows : {20000, 200000, 1000000, 10000000}) {
    SCOPED_TRACE(expected_rows);
    irs::SharedGroups shared{allocator, kLimit, 1};
    duckdb::GroupedAggregateHashTable table{context, allocator, types};
    irs::FirstGroups groups{shared, 1, expected_rows};
    duckdb::DataChunk chunk;
    chunk.Initialize(allocator, types);
    duckdb::DataChunk payload;
    VisitChunks(keys, 0, 1, [&](auto rows) {
      SetKeys(chunk, rows);
      groups.AddTo(table, chunk, payload, {});
    });
    EXPECT_GE(table.Count(), kLimit);
    if (expected_rows >= kRows) {
      EXPECT_LE(table.Count(), 2 * kRowsOfOne);
    }
  }
}

class BoundedTable {
 public:
  BoundedTable(irs::GroupBound& bound, size_t threads)
    : _in_bound{duckdb::BufferAllocator::Get(_context), bound},
      _groups{duckdb::BufferAllocator::Get(_context), bound, threads} {}

  void Add(std::span<const int64_t> keys) {
    Add(keys, [] {});
  }
  void Add(std::span<const int64_t> keys, const auto& before_adding) {
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::BufferAllocator::Get(_context), kTypes);
    duckdb::DataChunk payload;
    SetKeys(chunk, keys);
    if (_in_bound.Select(chunk, payload) != 0 &&
        _groups.CountAhead(_table, _in_bound, chunk, payload) != 0) {
      before_adding();
      _groups.AddTo(_table, _in_bound, {0});
    }
  }
  std::string Finish() { return _groups.Finish(_table); }
  std::vector<int64_t> Rows() {
    return ValuesOf(*_table.GetPartitionedData().GetPartitions()[0],
                    _groups.RowsInBound(_table), 0);
  }
  std::vector<int64_t> Groups() { return Distinct(Rows()); }
  void AddRowsPerGroup(std::vector<size_t>& rows_per_group) {
    const auto rows = _groups.RowsInBound(_table);
    const auto keys =
      ValuesOf(*_table.GetPartitionedData().GetPartitions()[0], rows, 0);
    const auto count_offset = _table.GetLayout().GetAggrOffset();
    for (size_t i = 0; i != rows.size(); ++i) {
      rows_per_group[keys[i]] += duckdb::Load<int64_t>(rows[i] + count_offset);
    }
  }
  void SkipLookups() { _table.SkipLookups(); }
  bool ComesInOrder(const irs::GroupBound& bound) {
    return irs::ComeInOrder(duckdb::BufferAllocator::Get(_context), bound,
                            _table);
  }
  void KeepAllGroups(bool keeps_all) {
    _groups.KeepAllGroups(_table, keeps_all);
  }
  void KnowOwnBest() { _groups.KnowOwnBest(_table); }
  void ReadNewGroups() { _groups.ReadNewGroups(_table); }
  void DropGroups(bool moves_rows) {
    _groups.ReadNewGroups(_table);
    auto best = _groups.BestRows(_table);
    if (moves_rows) {
      duckdb::TupleDataChunkState moved;
      _table.CompactRows(moved, best.data(), best.size(), _table.Capacity());
      _groups.MovedTo(_table);
    } else {
      _table.KeepRows(best.data(), best.size(), _table.Capacity());
    }
  }
  size_t Count() const { return _table.Count(); }
  void Abandon() {
    _groups.ForgetTable(_table);
    _table.Abandon();
  }

  static duckdb::GroupLimit FirstKeys(size_t limit) {
    duckdb::GroupLimit group_limit;
    group_limit.limit = limit;
    group_limit.AddColumn(0, duckdb::OrderType::ASCENDING,
                          duckdb::OrderByNullType::NULLS_LAST);
    return group_limit;
  }

  inline static const std::vector<LogicalType> kTypes{LogicalType::BIGINT};

 private:
  duckdb::ClientContext& _context = sdb::test::EngineContext();
  duckdb::GroupedAggregateHashTable _table{
    _context,
    duckdb::BufferAllocator::Get(_context),
    kTypes,
    std::vector<LogicalType>{},
    std::vector{CountOfRows()},
    duckdb::GroupedAggregateHashTable::GetCapacityForCount(
      4 * STANDARD_VECTOR_SIZE)};
  irs::GroupsInBound _in_bound;
  irs::BoundedGroups _groups;
};

TEST(KnownGroupsTest, ARoundCountsEachGroupOnce) {
  constexpr size_t kThreads = 8;
  Rng rng{11};
  for (const size_t distinct : {1, 700, 100000}) {
    const auto rows = RandomRows(400000, distinct, rng);
    const size_t groups_in_rows = Distinct(rows).size();
    for (const size_t limit : {distinct, distinct / 5 + 1, distinct / 50 + 1}) {
      SCOPED_TRACE(absl::StrCat("groups ", distinct, ", limit ", limit));
      irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                            BoundedTable::kTypes,
                            BoundedTable::FirstKeys(limit)};
      const auto round = bound.known_groups.RoundAfter(nullptr);
      std::vector<std::vector<duckdb::hash_t>> counted(kThreads);
      OnThreads(kThreads, [&](size_t worker) {
        round->Prepare();
        irs::TrackedVector<size_t> refused;
        VisitChunks(rows, worker, kThreads, [&](auto chunk) {
          std::vector<uint8_t> is_new(chunk.size(), 2);
          round->MarkNew(chunk, is_new, refused);
          for (size_t i = 0; i != chunk.size(); ++i) {
            ASSERT_LE(is_new[i], 1);
            if (is_new[i] != 0) {
              counted[worker].push_back(chunk[i]);
            }
          }
        });
      });
      const auto all = Joined(counted);
      EXPECT_EQ(all, Distinct(all));
      EXPECT_GE(all.size(),
                std::min(groups_in_rows - groups_in_rows / 5, 10 * limit));
      EXPECT_EQ(groups_in_rows > 10 * limit + 2000, round->IsFull());
    }
  }
}

TEST(KnownGroupsTest, AFailedAllocationFailsEveryThreadThatNeedsIt) {
  constexpr size_t kThreads = 4;
  constexpr size_t kLimit = 10000;
  duckdb::SharedBudget budget{duckdb::BufferPool::Get().Root(),
                              duckdb::SharedBudget::kUnlimited};
  duckdb::Allocator allocator{&budget};
  irs::GroupBound bound{allocator, BoundedTable::kTypes,
                        BoundedTable::FirstKeys(kLimit)};
  const auto round = bound.known_groups.RoundAfter(nullptr);
  ASSERT_EQ(0, budget.TrySetLimit(budget.Used()));
  OnThreads(kThreads, [&](size_t worker) {
    round->Prepare();
    Rng rng{worker};
    irs::TrackedVector<size_t> refused;
    std::vector<uint8_t> is_new(STANDARD_VECTOR_SIZE);
    const auto count_until_full = [&] {
      while (true) {
        round->MarkNew(RandomRows(is_new.size(), is_new.size(), rng), is_new,
                       refused);
      }
    };
    EXPECT_THROW(count_until_full(), irs::OutOfMemory);
    EXPECT_THROW(count_until_full(), irs::OutOfMemory);
  });
}

TEST(KnownGroupsTest, AFullRoundIsForgottenOnceTheNextOneStarts) {
  irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                        BoundedTable::kTypes, BoundedTable::FirstKeys(10)};
  auto& known = bound.known_groups;
  auto first = known.RoundAfter(nullptr);
  EXPECT_EQ(first, known.RoundAfter(nullptr));
  first->Prepare();
  Rng rng{12};
  irs::TrackedVector<size_t> refused;
  std::vector<uint8_t> is_new(STANDARD_VECTOR_SIZE);
  while (!first->IsFull()) {
    first->MarkNew(RandomRows(is_new.size(), is_new.size(), rng), is_new,
                   refused);
  }
  const auto second = known.RoundAfter(first);
  EXPECT_NE(first, second);
  EXPECT_EQ(second, known.RoundAfter(first));
  EXPECT_EQ(second, known.RoundAfter(nullptr));
  EXPECT_FALSE(second->IsFull());
  const std::weak_ptr<irs::CountingRound> forgotten = first;
  first.reset();
  EXPECT_TRUE(forgotten.expired());
}

TEST(GroupsInBoundTest, EveryRowGoesIntoTheTableOfItsHash) {
  constexpr size_t kDistinct = 5000;
  constexpr size_t kRows = 100 * STANDARD_VECTOR_SIZE;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  duckdb::GroupLimit group_limit;
  group_limit.limit = 2 * kDistinct;
  group_limit.AddColumn(0, duckdb::OrderType::ASCENDING,
                        duckdb::OrderByNullType::NULLS_LAST);
  Rng rng{57};
  for (const size_t most_neighbours : {1, 40, 5000}) {
    std::vector<int64_t> keys;
    std::vector<int64_t> sizes(kDistinct);
    while (keys.size() < kRows) {
      const size_t key = rng() % kDistinct;
      const size_t neighbours =
        std::min<size_t>(1 + rng() % most_neighbours, kRows - keys.size());
      keys.insert(keys.end(), neighbours, static_cast<int64_t>(key));
      sizes[key] += static_cast<int64_t>(neighbours);
    }
    for (const size_t radix_bits : {1, 4, 6}) {
      SCOPED_TRACE(absl::StrCat("up to ", most_neighbours, " neighbours, ",
                                radix_bits, " bits"));
      irs::GroupBound bound{allocator, types, group_limit};
      irs::GroupsInBound in_bound{allocator, bound};
      std::vector<std::unique_ptr<duckdb::GroupedAggregateHashTable>> tables;
      for (size_t part = 0; part != size_t{1} << radix_bits; ++part) {
        tables.push_back(std::make_unique<duckdb::GroupedAggregateHashTable>(
          context, allocator, types, std::vector<LogicalType>{},
          std::vector{CountOfRows()}));
      }
      duckdb::DataChunk chunk;
      chunk.Initialize(allocator, types);
      duckdb::DataChunk payload;
      VisitChunks(keys, 0, 1, [&](auto rows) {
        SetKeys(chunk, rows);
        ASSERT_EQ(rows.size(), in_bound.Select(chunk, payload));
        in_bound.SplitByHash(radix_bits);
        size_t rows_of_parts = 0;
        for (size_t part = 0; part != tables.size(); ++part) {
          if (in_bound.HasPart(part)) {
            auto& groups = in_bound.TakePart(part);
            rows_of_parts += groups.Count();
            groups.AddTo(*tables[part], {0});
          }
        }
        ASSERT_EQ(rows.size(), rows_of_parts);
      });
      std::vector<int64_t> found(kDistinct);
      for (size_t part = 0; part != tables.size(); ++part) {
        const auto& table = *tables[part];
        const auto rows = tables[part]->AllRows();
        const auto groups =
          ValuesOf(*table.GetPartitionedData().GetPartitions()[0], rows, 0);
        for (size_t i = 0; i != rows.size(); ++i) {
          ASSERT_EQ(part, duckdb::RadixPartitioning::ApplyMask(
                            table.HashOf(rows[i]), radix_bits));
          found[groups[i]] +=
            duckdb::Load<int64_t>(rows[i] + table.GetLayout().GetAggrOffset());
        }
      }
      EXPECT_EQ(sizes, found);
    }
  }
}

TEST(GroupsInBoundTest, RowsOfFrequentGroupsAreTakenApart) {
  constexpr size_t kRadixBits = 4;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  irs::GroupBound bound{allocator, BoundedTable::kTypes,
                        BoundedTable::FirstKeys(1'000'000)};
  irs::GroupsInBound in_bound{allocator, bound};
  duckdb::DataChunk chunk;
  chunk.Initialize(allocator, BoundedTable::kTypes);
  duckdb::DataChunk payload;
  const auto frequent_rows = [&](std::span<const int64_t> keys) {
    SetKeys(chunk, keys);
    EXPECT_EQ(keys.size(), in_bound.Select(chunk, payload));
    in_bound.SplitByHash(kRadixBits);
    size_t rows = in_bound.TakeRare().Count();
    size_t rows_of_parts = 0;
    for (size_t part = 0; part != size_t{1} << kRadixBits; ++part) {
      if (in_bound.HasPart(part)) {
        rows_of_parts += in_bound.TakePart(part).Count();
      }
    }
    EXPECT_EQ(rows, rows_of_parts);
    std::map<int64_t, size_t> found;
    if (in_bound.HasFrequent()) {
      duckdb::DataChunk frequent;
      frequent.Initialize(allocator, BoundedTable::kTypes);
      in_bound.TakeFrequent().AppendTo(frequent, payload);
      rows += frequent.size();
      const auto* const taken = FlatVector::GetData<int64_t>(frequent.data[0]);
      for (size_t i = 0; i != frequent.size(); ++i) {
        ++found[taken[i]];
      }
    }
    EXPECT_EQ(keys.size(), rows);
    return found;
  };
  std::vector<int64_t> keys(STANDARD_VECTOR_SIZE);
  std::map<int64_t, size_t> expected;
  for (size_t row = 0; row != keys.size(); ++row) {
    const bool is_frequent = row % 5 < 2;
    keys[row] = is_frequent ? 100 + static_cast<int64_t>(row % 5)
                            : 1000 + static_cast<int64_t>(row);
    if (is_frequent) {
      ++expected[keys[row]];
    }
  }
  EXPECT_TRUE(frequent_rows(keys).empty());
  in_bound.FindFrequent();
  EXPECT_EQ(expected, frequent_rows(keys));
  const std::vector<int64_t> few{100, 5000, 101, 6000};
  EXPECT_EQ((std::map<int64_t, size_t>{{100, 1}, {101, 1}}),
            frequent_rows(few));
  in_bound.FindFrequent();
  EXPECT_TRUE(frequent_rows(few).empty());
}

TEST(LimitedInputTest, TheCheapestLimiterDependsOnTheRowsPerGroup) {
  using enum irs::GroupLimiter;
  struct Case {
    double rare_part;
    double rows_per_group;
    double part_of_groups;
    double part_of_frequent_within_bound;
    double saved_work;
    irs::GroupLimiter cheapest;
    irs::GroupLimiter cheapest_on_shared_cores;
  };
  const auto cases = std::to_array<Case>({
    {1, 1, 0.1, 0, 0, FirstGroups, FirstGroups},
    {1, 5, 0.25, 0, 0, FirstGroups, FirstGroups},
    {1, 50, 0.25, 0, 0, Bound, Bound},
    {1, 1000, 1, 0, 0, Bound, Bound},
    {1, 1, 0.003, 0, 30, Bound, Bound},
    {1, 1, 0.1, 0, 30, FirstGroups, FirstGroups},
    {0.1, 1, 0.02, 0, 0, Bound, Bound},
    {0.1, 1, 0.5, 0, 0, None, None},
    {1, 1, 1, 0, 0, None, None},
    {0, 1e7, 1, 0, 0, Bound, Bound},
    {0.1, 1.6, 0.16, 0, 0, Bound, FirstGroups},
    {0.1, 1.6, 0.05, 0, 0, Bound, Bound},
    {0.1, 1.6, 0.16, 1, 0, None, FirstGroups},
  });
  for (const auto& input : cases) {
    SCOPED_TRACE(&input - cases.data());
    for (const bool threads_share_cores : {false, true}) {
      EXPECT_EQ(
        threads_share_cores ? input.cheapest_on_shared_cores : input.cheapest,
        irs::CheapestLimiter({
          .threads = 16,
          .threads_share_cores = threads_share_cores,
          .threads_share_caches = true,
          .is_partitioned = false,
          .in_key_order = false,
          .has_bound = true,
          .row_bytes = 32,
          .rare_part = input.rare_part,
          .rows_per_group = input.rows_per_group,
          .part_of_groups = input.part_of_groups,
          .part_of_frequent_within_bound = input.part_of_frequent_within_bound,
          .part_of_lookups_missed = 0,
          .saved_work = input.saved_work,
        }));
    }
  }
}

TEST(LimitedInputTest,
     APartitionedTableLimitsItsGroupsOnlyWhereManyAreLeftOut) {
  using enum irs::GroupLimiter;
  struct Case {
    double rows_per_group;
    double part_of_groups;
    irs::GroupLimiter any_groups;
    irs::GroupLimiter first_groups;
  };
  const auto cases = std::to_array<Case>({
    {1, 0.1, FirstGroups, Bound},
    {1, 0.75, None, None},
    {5, 0.25, FirstGroups, Bound},
    {5, 1, None, None},
    {20, 0.01, Bound, Bound},
    {200, 0.5, FirstGroups, Bound},
  });
  for (const auto& input : cases) {
    SCOPED_TRACE(&input - cases.data());
    for (const bool threads_share_cores : {false, true}) {
      for (const bool in_key_order : {false, true}) {
        EXPECT_EQ(in_key_order ? input.first_groups : input.any_groups,
                  irs::CheapestLimiter({
                    .threads = 16,
                    .threads_share_cores = threads_share_cores,
                    .threads_share_caches = true,
                    .is_partitioned = true,
                    .in_key_order = in_key_order,
                    .has_bound = true,
                    .row_bytes = 32,
                    .rare_part = 1,
                    .rows_per_group = input.rows_per_group,
                    .part_of_groups = input.part_of_groups,
                    .part_of_frequent_within_bound = 0,
                    .part_of_lookups_missed = 0,
                    .saved_work = 0,
                  }));
      }
    }
  }
}

TEST(LimitedInputTest, TwoThreadsOnOneCacheKeepNearlyAllGroupsTogether) {
  using enum irs::GroupLimiter;
  for (const bool threads_share_caches : {false, true}) {
    EXPECT_EQ(threads_share_caches ? Bound : None,
              irs::CheapestLimiter({
                .threads = 2,
                .threads_share_cores = false,
                .threads_share_caches = threads_share_caches,
                .is_partitioned = false,
                .in_key_order = false,
                .has_bound = true,
                .row_bytes = 32,
                .rare_part = 1,
                .rows_per_group = 50,
                .part_of_groups = 0.95,
                .part_of_frequent_within_bound = 0,
                .part_of_lookups_missed = 0,
                .saved_work = 0,
              }));
  }
}

TEST(RowSampleTest, RowsPerGroupLeaveFrequentGroupsOut) {
  constexpr size_t kInputRows = 10'000'000;
  constexpr size_t kChunk = 1000;
  struct Case {
    size_t groups;
    size_t rare_of_ten;
  };
  for (const auto [groups, rare_of_ten] :
       {Case{200'000, 10}, Case{1'000'000, 10}, Case{50'000, 1},
        Case{300'000, 5}, Case{size_t{1} << 60, 10}}) {
    for (const size_t threads : {1, 8}) {
      SCOPED_TRACE(absl::StrCat(groups, " groups, ", rare_of_ten,
                                " of 10 rows are of rare ones, ", threads,
                                " threads"));
      irs::RowSample sample{kInputRows, threads};
      std::atomic<size_t> sampled{0};
      std::vector<std::thread> workers;
      for (size_t worker = 0; worker != threads; ++worker) {
        workers.emplace_back([&, worker] {
          Rng rng{91 + worker};
          while (!sample.KnowsEnough()) {
            std::array<duckdb::hash_t, kChunk> hashes;
            absl::c_generate(hashes, [&] {
              const bool is_rare = rng() % 10 < rare_of_ten;
              return absl::StableHash(is_rare ? 100 + rng() % groups
                                              : rng() % 8);
            });
            sample.Add(hashes, hashes.size());
            sampled += hashes.size();
          }
        });
      }
      absl::c_for_each(workers, [](std::thread& worker) { worker.join(); });
      const double rare_part = static_cast<double>(rare_of_ten) / 10;
      EXPECT_LE(sampled,
                threads * kChunk + 4.5 * std::sqrt(kInputRows / rare_part));
      const double rows_per_group =
        std::max(1.0, rare_part * kInputRows / static_cast<double>(groups));
      EXPECT_NEAR(rare_part, sample.RarePart(), 0.03);
      EXPECT_NEAR(rows_per_group, sample.RowsPerRareGroup(),
                  0.6 * rows_per_group);
    }
  }
  Rng rng{17};
  std::array<duckdb::hash_t, STANDARD_VECTOR_SIZE> few;
  absl::c_generate(few, [&] { return absl::StableHash(rng() % 20); });
  irs::RowSample sample{kInputRows, 1};
  sample.Add(few, few.size());
  EXPECT_EQ(0, sample.RarePart());
  EXPECT_EQ(kInputRows, sample.RowsPerRareGroup());
}

TEST(RowSampleTest, KeysWithALongTailAreNotTakenForFew) {
  constexpr double kInputRows = 10'000'000;
  constexpr double kKeys = 1'000'000;
  constexpr size_t kMostTimesOff = 5;
  for (size_t seed = 0; seed != 20; ++seed) {
    SCOPED_TRACE(seed);
    Rng rng{100 + seed};
    std::uniform_real_distribution<double> part;
    irs::RowSample sample{kInputRows, 1};
    while (!sample.KnowsEnough()) {
      std::array<duckdb::hash_t, STANDARD_VECTOR_SIZE> hashes;
      absl::c_generate(hashes, [&] {
        return absl::StableHash(
          static_cast<uint64_t>(std::pow(kKeys, part(rng))));
      });
      sample.Add(hashes, hashes.size());
    }
    const double groups =
      sample.RarePart() * kInputRows / sample.RowsPerRareGroup();
    EXPECT_GT(groups, kKeys / kMostTimesOff);
    EXPECT_LT(groups, kKeys * kMostTimesOff);
  }
}

TEST(RowSampleTest, AChunkGivesOnlyTheShareOfItsThread) {
  constexpr size_t kThreads = 1000;
  constexpr size_t kShare = 64;
  std::array<duckdb::hash_t, STANDARD_VECTOR_SIZE> hashes;
  for (size_t i = 0; i != hashes.size(); ++i) {
    hashes[i] = absl::StableHash(i < kShare / 2 ? i : 1000 + i % 7);
  }
  irs::RowSample sample{10'000, kThreads};
  sample.Add(hashes, hashes.size());
  EXPECT_NEAR(0.5, sample.RarePart(), 0.01);
  for (size_t i = 0; i != kThreads; ++i) {
    sample.Add(hashes, hashes.size());
  }
  EXPECT_TRUE(sample.KnowsEnough());
  EXPECT_EQ(0, sample.RarePart());
  EXPECT_TRUE(sample.IsFrequent(hashes[0]));
  EXPECT_FALSE(sample.IsFrequent(absl::StableHash(uint64_t{12345})));
}

TEST(RowSampleTest, FrequentGroupsLieWithinTheBoundOrBeyondIt) {
  constexpr double kPartOfGroups = 0.3;
  constexpr size_t kRare = 2;
  constexpr std::array<size_t, 8> kKinds{kRare, 0, 1, 0, kRare, 1, 0, 1};
  auto& allocator = duckdb::BufferAllocator::Get(sdb::test::EngineContext());
  Rng rng{37};
  struct Case {
    std::array<int64_t, 2> frequent;
    double part_within;
  };
  for (const auto& [frequent, part_within] :
       {Case{{-5, 0}, 1}, Case{{5'000'000, 5'000'001}, 0},
        Case{{-5, 5'000'000}, 0.5}, Case{{250'000, 350'000}, 0.5}}) {
    SCOPED_TRACE(absl::StrCat(frequent[0], " and ", frequent[1]));
    irs::GroupBound bound{allocator, BoundedTable::kTypes,
                          BoundedTable::FirstKeys(300'000)};
    irs::GroupsInBound in_bound{allocator, bound};
    std::vector<int64_t> keys(STANDARD_VECTOR_SIZE);
    for (size_t i = 0; i != keys.size(); ++i) {
      const size_t kind = kKinds[i % kKinds.size()];
      keys[i] = kind == kRare ? static_cast<int64_t>(rng() % 1'000'000)
                              : frequent[kind];
    }
    duckdb::DataChunk chunk;
    chunk.Initialize(allocator, BoundedTable::kTypes);
    duckdb::DataChunk payload;
    SetKeys(chunk, keys);
    ASSERT_EQ(keys.size(), in_bound.Select(chunk, payload));
    irs::RowSample sample{1'000'000, 1};
    sample.Add(in_bound.HashesOfRuns(), in_bound.Count());
    EXPECT_NEAR(part_within,
                in_bound.PartOfFrequentWithin(sample, kPartOfGroups), 0.02);
  }
}

TEST(GroupsInBoundTest, CollectedGroupsAreThoseInTheBound) {
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  constexpr size_t kLimit = 10;
  irs::GroupBound bound{allocator, BoundedTable::kTypes,
                        BoundedTable::FirstKeys(kLimit)};
  irs::GroupsInBound in_bound{allocator, bound};
  duckdb::DataChunk chunk;
  chunk.Initialize(allocator, BoundedTable::kTypes);
  duckdb::DataChunk payload;
  duckdb::DataChunk collected;
  collected.Initialize(allocator, BoundedTable::kTypes);
  std::vector<int64_t> keys(STANDARD_VECTOR_SIZE);
  absl::c_iota(keys, int64_t{0});
  SetKeys(chunk, keys);
  const size_t kept = in_bound.Select(chunk, payload);
  ASSERT_GE(kept, kLimit);
  ASSERT_LT(kept, keys.size());
  in_bound.SplitByHash(0);
  in_bound.TakeRare().AppendTo(collected, payload);
  in_bound.TakeRare().AppendTo(collected, payload);
  ASSERT_EQ(2 * kept, collected.size());
  const auto* const found = FlatVector::GetData<int64_t>(collected.data[0]);
  for (size_t i = 0; i != 2 * kept; ++i) {
    ASSERT_EQ(static_cast<int64_t>(i % kept), found[i]);
  }
}

TEST(BoundedGroupsTest, GroupsWhoseRowsWereLeftOutAreBeyondTheBound) {
  using Keys = std::vector<int64_t>;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  for (const size_t threads : {1, 4}) {
    SCOPED_TRACE(threads);
    irs::GroupBound bound{allocator, BoundedTable::kTypes,
                          BoundedTable::FirstKeys(3)};
    BoundedTable table{bound, threads};
    table.Add(Keys{2, 50, 90});
    Keys many(100);
    absl::c_iota(many, int64_t{0});
    table.Add(many);
    table.Finish();
    const auto groups = table.Groups();
    ASSERT_GE(groups.size(), 3);
    EXPECT_LE(groups.size(), 4);
    EXPECT_EQ((Keys{0, 1, 2}), Keys(groups.begin(), groups.begin() + 3));
  }
}

TEST(BoundedGroupsTest, NoGroupIsDroppedWhileAllAreKept) {
  constexpr size_t kLimit = 5000;
  constexpr size_t kRows = 100000;
  constexpr uint64_t kGroups = 5400;
  Rng rng{31};
  const auto random_keys = [&](uint64_t groups) {
    std::vector<int64_t> keys(kRows);
    absl::c_generate(keys,
                     [&] { return static_cast<int64_t>(rng() % groups); });
    return keys;
  };
  const auto few = random_keys(kGroups);
  const auto many = random_keys(4 * kGroups);
  for (const size_t threads : {1, 4}) {
    SCOPED_TRACE(threads);
    irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                          BoundedTable::kTypes,
                          BoundedTable::FirstKeys(kLimit)};
    BoundedTable table{bound, threads};
    const auto add = [&](const std::vector<int64_t>& keys) {
      VisitChunks(keys, 0, 1, [&](auto rows) { table.Add(rows); });
    };
    table.KeepAllGroups(true);
    add(few);
    EXPECT_FALSE(bound.boundary.Key().HasValue());
    EXPECT_EQ(Distinct(few), table.Groups());

    table.KeepAllGroups(false);
    add(many);
    ASSERT_TRUE(bound.boundary.Key().HasValue());
    auto all = few;
    all.insert(all.end(), many.begin(), many.end());
    all = Distinct(all);
    const auto groups = table.Groups();
    EXPECT_LT(groups.size(), all.size() / 2);
    EXPECT_TRUE(std::equal(all.begin(), all.begin() + kLimit, groups.begin()));
  }
}

TEST(BoundedGroupsTest, ATableTellsWhetherItsKeysCameInOrder) {
  constexpr int64_t kGroups = 20000;
  constexpr int64_t kBlock = 5000;
  constexpr int64_t kNear = 50;
  Rng rng{5};
  const auto come_in_order = [&](const auto& key_of, int64_t rows) {
    std::vector<int64_t> keys(rows);
    absl::c_generate(keys,
                     [&, i = int64_t{0}]() mutable { return key_of(i++); });
    irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                          BoundedTable::kTypes,
                          BoundedTable::FirstKeys(2 * kGroups)};
    BoundedTable table{bound, 4};
    VisitChunks(keys, 0, 1, [&](auto chunk) { table.Add(chunk); });
    return table.ComesInOrder(bound);
  };
  const auto same = [](int64_t i) { return i; };
  EXPECT_TRUE(come_in_order(same, kGroups));
  EXPECT_TRUE(come_in_order([](int64_t i) { return -i; }, kGroups));
  EXPECT_TRUE(come_in_order([](int64_t i) { return i / 10; }, kGroups));
  EXPECT_TRUE(come_in_order(
    [](int64_t i) { return i % kBlock + (kGroups - i / kBlock) * kBlock; },
    kGroups));
  EXPECT_TRUE(come_in_order(
    [&](int64_t i) { return i + static_cast<int64_t>(rng() % kNear); },
    kGroups));
  EXPECT_FALSE(come_in_order(
    [&](int64_t) { return static_cast<int64_t>(rng() % kGroups); }, kGroups));
  EXPECT_FALSE(come_in_order(
    [](int64_t i) { return i % 2 == 0 ? i : 2 * kGroups - i; }, kGroups));
  EXPECT_FALSE(come_in_order(same, 50));
}

TEST(BoundedGroupsTest, GroupsKeepTheirRowsHoweverOftenTheBoundChanges) {
  constexpr size_t kRowsPerGroup = 3;
  constexpr size_t kRowsAtOnce = 4;
  std::vector<int64_t> keys;
  for (int64_t end = 80000; end != 0; end -= kRowsAtOnce) {
    for (size_t row = 0; row != kRowsPerGroup; ++row) {
      for (size_t i = 1; i <= kRowsAtOnce; ++i) {
        keys.push_back(end - static_cast<int64_t>(i));
      }
    }
  }
  for (const size_t threads : {1, 4}) {
    SCOPED_TRACE(threads);
    irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                          BoundedTable::kTypes, BoundedTable::FirstKeys(1)};
    BoundedTable table{bound, threads};
    table.SkipLookups();
    for (size_t begin = 0; begin != keys.size(); begin += kRowsAtOnce) {
      table.Add(std::span{keys}.subspan(begin, kRowsAtOnce));
    }
    table.Finish();
    EXPECT_EQ(std::vector<int64_t>(kRowsPerGroup, 0), table.Rows());
  }
}

TEST(GroupBoundTest, HashesStartWhereTheFewestRowsLie) {
  duckdb::GroupLimit limit;
  limit.limit = 10;
  limit.by_hash = true;
  irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                        BoundedTable::kTypes, limit};
  EXPECT_FALSE(bound.KnowsFirstHash());
  std::vector<duckdb::hash_t> hashes;
  for (const duckdb::hash_t range : {0, 1, 2, 3, 4, 6, 7}) {
    hashes.insert(hashes.end(), range == 4 ? 1 : 100, range << 61 | 5);
  }
  bound.ChooseFirstHash(hashes);
  EXPECT_EQ(duckdb::hash_t{5} << 61, bound.FirstHash());
  bound.ChooseFirstHash({});
  EXPECT_EQ(duckdb::hash_t{5} << 61, bound.FirstHash());
  bound.Reset();
  EXPECT_FALSE(bound.KnowsFirstHash());
}

TEST(BoundedGroupsTest, ABoundByHashKeepsTheGroupsWithTheSmallestHashes) {
  constexpr size_t kLimit = 10;
  constexpr size_t kGroups = 5000;
  constexpr size_t kThreads = 4;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  std::vector<int64_t> keys(200000);
  for (size_t i = 0; i != keys.size(); ++i) {
    keys[i] = static_cast<int64_t>(i % kGroups);
  }
  duckdb::GroupLimit limit;
  limit.limit = kLimit;
  limit.by_hash = true;
  irs::GroupBound bound{allocator, BoundedTable::kTypes, limit};
  std::vector<std::vector<int64_t>> kept(kThreads);
  std::vector<std::unique_ptr<BoundedTable>> tables(kThreads);
  OnThreads(kThreads, [&](size_t worker) {
    tables[worker] = std::make_unique<BoundedTable>(bound, kThreads);
    VisitChunks(keys, worker, kThreads,
                [&](auto rows) { tables[worker]->Add(rows); });
    tables[worker]->Finish();
  });
  for (size_t i = 0; i != kThreads; ++i) {
    kept[i] = tables[i]->Groups();
    EXPECT_EQ(kept[i].size(), tables[i]->Rows().size());
  }

  std::vector<std::pair<duckdb::hash_t, int64_t>> by_hash;
  duckdb::DataChunk chunk;
  chunk.Initialize(allocator, BoundedTable::kTypes);
  for (size_t begin = 0; begin < kGroups; begin += STANDARD_VECTOR_SIZE) {
    const auto some = std::span{keys}.subspan(
      begin, std::min<size_t>(kGroups - begin, STANDARD_VECTOR_SIZE));
    SetKeys(chunk, some);
    duckdb::Vector hashes{LogicalType::HASH};
    chunk.Hash(hashes);
    for (size_t i = 0; i != some.size(); ++i) {
      by_hash.emplace_back(
        FlatVector::GetData<duckdb::hash_t>(hashes)[i] ^ bound.FirstHash(),
        some[i]);
    }
  }
  absl::c_sort(by_hash);
  std::vector<int64_t> wanted;
  for (size_t i = 0; i != kLimit; ++i) {
    wanted.push_back(by_hash[i].second);
  }
  absl::c_sort(wanted);
  const auto groups = Distinct(Joined(kept));
  EXPECT_TRUE(absl::c_includes(groups, wanted));
  EXPECT_LE(groups.size(), 2 * kLimit);
}

TEST(BoundedGroupsTest, MoreNewGroupsThanTheLimitAreCutByTheirOwnBound) {
  using Keys = std::vector<int64_t>;
  irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                        BoundedTable::kTypes, BoundedTable::FirstKeys(20)};
  BoundedTable table{bound, 4};
  Keys keys(30);
  absl::c_iota(keys, int64_t{0});
  table.Add(keys);
  ASSERT_TRUE(bound.boundary.Key().HasValue());
  table.Finish();
  keys.resize(20);
  EXPECT_EQ(keys, table.Groups());
}

TEST(BoundedGroupsTest, ABoundCoversTheLimitWhereATableHoldsGroupsTwice) {
  using Keys = std::vector<int64_t>;
  constexpr size_t kLimit = 20;
  irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                        BoundedTable::kTypes, BoundedTable::FirstKeys(kLimit)};
  BoundedTable table{bound, 4};
  const Keys even{0, 2, 4, 6, 8, 10, 12, 14, 16, 18};
  table.Add(even);
  table.Abandon();
  table.Add(even);
  table.Add(Keys{1, 3, 5, 7, 9});
  table.Add(Keys{100, 101, 102, 103, 104, 105, 106});
  table.Finish();
  EXPECT_GE(table.Groups().size(), kLimit);
}

TEST(BoundedGroupsTest, GroupsHeldTwiceStayRepeatedWhenOthersJoinThem) {
  constexpr size_t kLimit = 2000;
  irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                        BoundedTable::kTypes, BoundedTable::FirstKeys(kLimit)};
  BoundedTable table{bound, 4};
  std::vector<int64_t> low(1500);
  absl::c_iota(low, int64_t{0});
  table.KeepAllGroups(true);
  table.Add(low);
  table.Abandon();
  table.Add(low);
  table.KeepAllGroups(false);
  std::vector<int64_t> high(STANDARD_VECTOR_SIZE);
  absl::c_iota(high, 100000);
  table.Add(high);
  table.ReadNewGroups();
  table.Finish();
  const auto groups = table.Groups();
  ASSERT_GE(groups.size(), kLimit);
  EXPECT_EQ(low,
            std::vector<int64_t>(groups.begin(), groups.begin() + low.size()));
}

TEST(BoundedGroupsTest, ABoundThatComesWhileATableFinishesCutsItsGroups) {
  using Keys = std::vector<int64_t>;
  irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                        BoundedTable::kTypes, BoundedTable::FirstKeys(20)};
  BoundedTable late{bound, 4};
  for (const auto& keys :
       {Keys{0, 100}, Keys{50, 60}, Keys{70, 80}, Keys{200}}) {
    late.Add(keys);
  }
  EXPECT_EQ("", late.Finish());
  BoundedTable other{bound, 4};
  Keys enough(20);
  absl::c_iota(enough, int64_t{131});
  other.Add(enough);
  ASSERT_TRUE(bound.boundary.Key().HasValue());
  EXPECT_EQ((Keys{0, 50, 60, 70, 80, 100}), late.Groups());
}

TEST(BoundedGroupsTest, ThreadsKeepTheFirstGroupsAndFewMore) {
  constexpr size_t kRows = 400000;
  Rng rng{12};
  for (const size_t distinct : {kRows, kRows / 8}) {
    std::vector<int64_t> keys(kRows);
    for (size_t i = 0; i != kRows; ++i) {
      keys[i] = static_cast<int64_t>(i % distinct);
    }
    absl::c_shuffle(keys, rng);
    for (const size_t limit : {1, 10, 1000, 5000, 30000}) {
      for (const auto& [threads, tables] :
           std::vector<std::pair<int, int>>{{1, 1}, {1, 3}, {2, 2}, {16, 16}}) {
        for (const size_t chunks_until_cleared : {1000, 3}) {
          SCOPED_TRACE(absl::StrCat("groups ", distinct, ", limit ", limit,
                                    ", threads ", threads, ", tables ", tables,
                                    ", cleared after ", chunks_until_cleared,
                                    " chunks"));
          const auto kept =
            KeptGroups(keys, limit, threads, tables, chunks_until_cleared);
          EXPECT_FALSE(kept.bound.empty());
          const auto groups = Distinct(kept.groups);
          ASSERT_GE(groups.size(), limit);
          for (size_t i = 0; i != limit; ++i) {
            ASSERT_EQ(static_cast<int64_t>(i), groups[i]);
          }
          if (distinct == kRows && limit <= 1000) {
            EXPECT_LT(kept.groups.size(), kRows / 4);
          }
        }
      }
    }
  }
}

TEST(BoundedGroupsTest, GroupsOfManyRowsThatGetBetterWithEveryVector) {
  constexpr size_t kRows = 100000;
  constexpr size_t kRowsPerGroup = 12;
  std::vector<int64_t> keys(kRows);
  for (size_t i = 0; i != kRows; ++i) {
    keys[i] = static_cast<int64_t>((kRows - 1 - i) / kRowsPerGroup);
  }
  for (const size_t limit : {1, 100, 1000}) {
    for (const int threads : {1, 8}) {
      SCOPED_TRACE(absl::StrCat("limit ", limit, ", threads ", threads));
      const auto kept = KeptGroups(keys, limit, threads, threads, 1000);
      const auto groups = Distinct(kept.groups);
      ASSERT_GE(groups.size(), limit);
      for (size_t i = 0; i != limit; ++i) {
        ASSERT_EQ(static_cast<int64_t>(i), groups[i]);
      }
    }
  }
}

TEST(BoundedGroupsTest, TheBoundFollowsGroupsThatAlwaysGetBetter) {
  constexpr size_t kTables = 2;
  for (const size_t limit : {1, 10, 1000}) {
    SCOPED_TRACE(limit);
    const size_t rows = 40 * limit + 10000;
    const size_t at_once = std::min<size_t>(2 * limit, STANDARD_VECTOR_SIZE);
    std::array<std::vector<int64_t>, kTables> keys;
    for (size_t i = 0; i != rows; ++i) {
      keys[i % kTables].push_back(static_cast<int64_t>(rows - 1 - i));
    }
    irs::GroupBound bound{duckdb::Allocator::DefaultAllocator(),
                          BoundedTable::kTypes, BoundedTable::FirstKeys(limit)};
    const auto first = bound.known_groups.RoundAfter(nullptr);
    std::array<BoundedTable, kTables> tables{BoundedTable{bound, 4},
                                             BoundedTable{bound, 4}};
    for (size_t begin = 0; begin < keys[0].size(); begin += at_once) {
      const size_t count = std::min(at_once, keys[0].size() - begin);
      for (size_t i = 0; i != kTables; ++i) {
        tables[i].Add(std::span{keys[i]}.subspan(begin, count));
      }
    }
    EXPECT_NE(first, bound.known_groups.RoundAfter(nullptr));
    std::vector<int64_t> groups;
    for (auto& table : tables) {
      table.Finish();
      absl::c_copy(table.Groups(), std::back_inserter(groups));
    }
    absl::c_sort(groups);
    ASSERT_GE(groups.size(), limit);
    EXPECT_LE(groups.size(), 3 * limit + 2 * STANDARD_VECTOR_SIZE);
    for (size_t i = 0; i != limit; ++i) {
      ASSERT_EQ(static_cast<int64_t>(i), groups[i]);
    }
  }
}

TEST(BoundedGroupsTest, OneThreadKnowsTheRowsOfItsBestGroups) {
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  constexpr size_t kLimit = 3000;
  Rng rng{19};
  for (const bool gets_better : {false, true}) {
    SCOPED_TRACE(gets_better);
    irs::GroupBound bound{allocator, BoundedTable::kTypes,
                          BoundedTable::FirstKeys(kLimit)};
    duckdb::GroupedAggregateHashTable table{context, allocator,
                                            BoundedTable::kTypes};
    irs::GroupsInBound in_bound{allocator, bound};
    irs::BoundedGroups groups{allocator, bound, 1};
    std::vector<int64_t> all;
    size_t moves = 0;
    for (int64_t next = 1 << 30; all.size() < 60 * STANDARD_VECTOR_SIZE;) {
      std::vector<int64_t> keys(STANDARD_VECTOR_SIZE);
      for (auto& key : keys) {
        key = gets_better ? --next : static_cast<int64_t>(rng() % (1 << 20));
      }
      all.insert(all.end(), keys.begin(), keys.end());
      duckdb::DataChunk chunk;
      chunk.Initialize(allocator, BoundedTable::kTypes);
      duckdb::DataChunk payload;
      SetKeys(chunk, keys);
      if (in_bound.Select(chunk, payload) != 0) {
        groups.AddTo(table, in_bound, {});
      }
      if (table.Count() < 2 * kLimit) {
        continue;
      }
      groups.ReadNewGroups(table);
      ASSERT_LE(groups.KeptPart(table), 0.5);
      auto best = groups.BestRows(table);
      ASSERT_EQ(kLimit, best.size());
      duckdb::TupleDataChunkState moved;
      table.CompactRows(moved, best.data(), best.size(), table.Capacity());
      groups.MovedTo(table);
      ASSERT_EQ(kLimit, table.Count());
      ++moves;
    }
    EXPECT_GE(moves, 1);
    groups.Finish(table);
    auto kept = ValuesOf(*table.GetPartitionedData().GetPartitions()[0],
                         groups.BestRows(table), 0);
    absl::c_sort(kept);
    all = Distinct(std::move(all));
    all.resize(kLimit);
    EXPECT_EQ(all, kept);
  }
}

TEST(BoundedGroupsTest, OneThreadKeepsNoCopiesOfTheTextsOfItsBestGroups) {
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  constexpr size_t kLimit = 3000;
  constexpr size_t kLength = 1000;
  const std::vector<LogicalType> types{LogicalType::VARCHAR};
  const auto text_of = [](uint64_t number) {
    return absl::StrCat(std::string(kLength, 'x'),
                        absl::Dec(number, absl::kZeroPad8));
  };
  Rng rng{23};
  irs::GroupBound bound{allocator, types, BoundedTable::FirstKeys(kLimit)};
  duckdb::GroupedAggregateHashTable table{context, allocator, types};
  irs::GroupsInBound in_bound{allocator, bound};
  irs::BoundedGroups groups{allocator, bound, 1};
  std::vector<std::string> all;
  size_t moves = 0;
  while (all.size() < 16 * STANDARD_VECTOR_SIZE) {
    duckdb::DataChunk chunk;
    chunk.Initialize(allocator, types);
    duckdb::DataChunk payload;
    for (size_t row = 0; row != STANDARD_VECTOR_SIZE; ++row) {
      all.push_back(text_of(rng() % (1 << 20)));
      chunk.data[0].SetValue(row, duckdb::Value{all.back()});
    }
    chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
    if (in_bound.Select(chunk, payload) != 0) {
      groups.AddTo(table, in_bound, {});
    }
    if (table.Count() >= 2 * kLimit) {
      groups.ReadNewGroups(table);
      auto best = groups.BestRows(table);
      duckdb::TupleDataChunkState moved;
      table.CompactRows(moved, best.data(), best.size(), table.Capacity());
      groups.MovedTo(table);
      ++moves;
    }
  }
  EXPECT_GE(moves, 1);
  EXPECT_NE(0, groups.AllocatedBytes());
  EXPECT_LT(groups.AllocatedBytes(), kLimit * kLength / 2);
  groups.Finish(table);
  std::vector<std::string> kept;
  for (const auto* const row : groups.BestRows(table)) {
    kept.push_back(
      duckdb::Load<duckdb::string_t>(row + table.GetLayout().GetOffsets()[0])
        .GetString());
  }
  absl::c_sort(kept);
  absl::c_sort(all);
  all.erase(std::ranges::unique(all).begin(), all.end());
  all.resize(kLimit);
  EXPECT_EQ(all, kept);
}

TEST(BoundedGroupsTest, OnlyGroupsInTheBoundOfTheirOwnChunkAreAdded) {
  constexpr size_t kLimit = 1000;
  irs::GroupBound bound{
    duckdb::BufferAllocator::Get(sdb::test::EngineContext()),
    BoundedTable::kTypes, BoundedTable::FirstKeys(kLimit)};
  std::vector<int64_t> keys(3 * STANDARD_VECTOR_SIZE);
  absl::c_iota(keys, 0);
  Rng rng{31};
  absl::c_shuffle(keys, rng);
  std::vector<std::unique_ptr<BoundedTable>> tables;
  std::vector<size_t> added;
  for (size_t begin = 0; begin != keys.size(); begin += STANDARD_VECTOR_SIZE) {
    tables.push_back(std::make_unique<BoundedTable>(bound, 3));
    tables.back()->Add(std::span{keys}.subspan(begin, STANDARD_VECTOR_SIZE));
    added.push_back(tables.back()->Count());
  }
  EXPECT_LE(added[0], kLimit + 1);
  EXPECT_LE(added[2], 6 * kLimit / 10);
  std::vector<int64_t> groups;
  for (const auto& table : tables) {
    table->Finish();
    absl::c_copy(table->Groups(), std::back_inserter(groups));
  }
  absl::c_sort(groups);
  ASSERT_GE(groups.size(), kLimit);
  for (size_t i = 0; i != kLimit; ++i) {
    ASSERT_EQ(static_cast<int64_t>(i), groups[i]);
  }
}

TEST(BoundedGroupsTest, ATableThatSeesAllGroupsKeepsThoseInTheSharedBound) {
  constexpr size_t kLimit = 3000;
  irs::GroupBound bound{
    duckdb::BufferAllocator::Get(sdb::test::EngineContext()),
    BoundedTable::kTypes, BoundedTable::FirstKeys(kLimit)};
  const auto add = [&](BoundedTable& table, int64_t step) {
    std::vector<int64_t> keys(4 * kLimit);
    for (size_t i = 0; i != keys.size(); ++i) {
      keys[i] = static_cast<int64_t>(i) * step;
    }
    Rng rng{29};
    absl::c_shuffle(keys, rng);
    VisitChunks(keys, 0, 1, [&](auto rows) { table.Add(rows); });
  };
  BoundedTable table{bound, 2};
  add(table, 2);
  table.KnowOwnBest();
  BoundedTable other{bound, 2};
  add(other, 1);
  other.KnowOwnBest();
  other.Finish();
  EXPECT_EQ(kLimit, other.Groups().size());
  table.Finish();
  const auto groups = table.Groups();
  EXPECT_EQ(kLimit / 2, groups.size());
  EXPECT_EQ(kLimit - 2, groups.back());
}

TEST(BoundedGroupsTest, GroupsCountedBeforeATableKnowsItsBestOnesStay) {
  constexpr size_t kLimit = 1500;
  irs::GroupBound bound{
    duckdb::BufferAllocator::Get(sdb::test::EngineContext()),
    BoundedTable::kTypes, BoundedTable::FirstKeys(kLimit)};
  BoundedTable table{bound, 4};
  std::vector<int64_t> keys(STANDARD_VECTOR_SIZE);
  absl::c_iota(keys, int64_t{STANDARD_VECTOR_SIZE});
  table.Add(keys);
  ASSERT_GE(table.Count(), kLimit);
  absl::c_iota(keys, int64_t{0});
  table.Add(keys, [&] {
    table.ReadNewGroups();
    table.KnowOwnBest();
  });
  table.Finish();
  keys.resize(kLimit);
  EXPECT_EQ(keys, table.Groups());
}

TEST(BoundedGroupsTest, FirstGroupsKeepAllRowsInAnyOrderOfSteps) {
  constexpr size_t kRounds = 600;
  for (size_t round = 0; round != kRounds; ++round) {
    Rng rng{round};
    const auto below = [&](size_t end) { return rng() % end; };
    const size_t limit = std::array{1, 20, 300, 3000}[below(4)];
    const size_t threads = size_t{1} << below(4);
    const size_t groups = limit * (1 + below(60)) + below(5000);
    const size_t chunks = 20 + below(60);
    const size_t kind = below(4);
    const size_t few_steps = 1 + below(20);
    SCOPED_TRACE(absl::StrCat("round ", round, ", limit ", limit, ", threads ",
                              threads, ", groups ", groups, ", chunks ", chunks,
                              ", keys of kind ", kind));
    irs::GroupBound bound{
      duckdb::BufferAllocator::Get(sdb::test::EngineContext()),
      BoundedTable::kTypes, BoundedTable::FirstKeys(limit)};
    std::vector<std::unique_ptr<BoundedTable>> tables;
    for (size_t i = 0; i != threads; ++i) {
      tables.push_back(std::make_unique<BoundedTable>(bound, threads));
    }
    const size_t frequent = below(groups);
    const auto key_in = [&](size_t chunk) -> size_t {
      const size_t key = below(groups);
      switch (kind) {
        case 0:
          return key;
        case 1:
          return below(3) == 0 ? key : frequent;
        case 2:
          return ((chunks - 1 - chunk) * groups + key) / chunks;
        default:
          return (chunk * 7 % chunks * groups + key) / chunks;
      }
    };
    const auto step = [&](BoundedTable& table) {
      switch (below(4 * few_steps)) {
        case 0:
          return table.ReadNewGroups();
        case 1:
          table.ReadNewGroups();
          return table.KnowOwnBest();
        case 2:
          return table.DropGroups(false);
        case 3:
          return table.DropGroups(true);
        default:
          return;
      }
    };
    std::vector<size_t> wanted(groups);
    for (size_t chunk = 0; chunk != chunks; ++chunk) {
      std::vector<int64_t> keys(1 + below(STANDARD_VECTOR_SIZE));
      for (auto& key : keys) {
        key = static_cast<int64_t>(key_in(chunk));
        ++wanted[key];
      }
      auto& table = *tables[below(threads)];
      table.Add(keys, [&] { step(table); });
      step(table);
      if (below(8 * few_steps) == 0) {
        table.KeepAllGroups(below(2) == 0);
      }
    }
    std::vector<size_t> found(groups);
    for (const auto& table : tables) {
      if (bound.Contains(table->Finish())) {
        table->AddRowsPerGroup(found);
      }
    }
    for (size_t key = 0, first = 0; key != groups && first != limit; ++key) {
      if (wanted[key] != 0) {
        ASSERT_EQ(wanted[key], found[key]) << "key " << key;
        ++first;
      }
    }
  }
}

TEST(BoundedGroupsTest, GroupsThatComeAgainCountOnce) {
  constexpr size_t kRows = 150 * STANDARD_VECTOR_SIZE;
  std::vector<int64_t> keys(kRows);
  for (size_t i = 0; i != kRows; ++i) {
    keys[i] = static_cast<int64_t>(i % 4 == 3 ? i - 2 : i);
  }
  const auto wanted = Distinct(keys);
  for (const bool is_shuffled : {false, true}) {
    if (is_shuffled) {
      Rng rng{16};
      absl::c_shuffle(keys, rng);
    }
    for (const size_t limit : {100, 1500, 50000, 200000}) {
      for (const size_t tables : {1, 4}) {
        for (const size_t chunks_until_cleared : {1000, 5}) {
          SCOPED_TRACE(absl::StrCat("shuffled ", is_shuffled, ", limit ", limit,
                                    ", tables ", tables, ", cleared after ",
                                    chunks_until_cleared, " chunks"));
          const auto kept =
            KeptGroups(keys, limit, 4, tables, chunks_until_cleared, false);
          EXPECT_TRUE(!kept.bound.empty() || 2 * limit > wanted.size());
          const auto groups = Distinct(kept.groups);
          ASSERT_GE(groups.size(), limit);
          ASSERT_TRUE(
            std::equal(wanted.begin(), wanted.begin() + limit, groups.begin()));
        }
      }
    }
  }
}

TEST(BoundedGroupsTest, FewGroupsAreFoundByEveryThreadAlone) {
  constexpr size_t kRows = 200 * STANDARD_VECTOR_SIZE;
  Rng rng{21};
  for (const size_t distinct : {700, 3000, 9000}) {
    std::vector<int64_t> keys(kRows);
    for (size_t i = 0; i != kRows; ++i) {
      keys[i] = static_cast<int64_t>(i % distinct);
    }
    absl::c_shuffle(keys, rng);
    for (const size_t limit : {600, 1000, 2000}) {
      for (const size_t tables : {1, 4}) {
        for (const size_t chunks_until_cleared : {1000, 1, 5}) {
          for (const bool looks_up : {true, false}) {
            SCOPED_TRACE(absl::StrCat("distinct ", distinct, ", limit ", limit,
                                      ", tables ", tables, ", cleared after ",
                                      chunks_until_cleared,
                                      " chunks, looks up ", looks_up));
            const auto groups = Distinct(
              KeptGroups(keys, limit, 4, tables, chunks_until_cleared, looks_up)
                .groups);
            const size_t wanted = std::min(limit, distinct);
            ASSERT_GE(groups.size(), wanted);
            for (size_t i = 0; i != wanted; ++i) {
              ASSERT_EQ(static_cast<int64_t>(i), groups[i]);
            }
          }
        }
      }
    }
  }
}

TEST(BoundedGroupsTest, TheBoundOfGroupsThatRepeatEndsNearTheLimit) {
  constexpr size_t kDistinct = 50000;
  constexpr size_t kRepeats = 40;
  Rng rng{18};
  std::vector<int64_t> keys(kDistinct * kRepeats);
  for (size_t i = 0; i != keys.size(); ++i) {
    keys[i] = static_cast<int64_t>(i % kDistinct);
  }
  absl::c_shuffle(keys, rng);
  for (const size_t limit : {100, 1000, 4000}) {
    for (const size_t threads : {2, 4, 16}) {
      SCOPED_TRACE(absl::StrCat("limit ", limit, ", threads ", threads));
      const auto kept = KeptGroups(keys, limit, threads, threads, keys.size());
      ASSERT_EQ(1 + sizeof(int64_t), kept.bound.size());
      const auto last = static_cast<int64_t>(
        absl::big_endian::Load64(kept.bound.data() + 1) ^ (uint64_t{1} << 63));
      EXPECT_GE(last + 1, limit);
      EXPECT_LE(last + 1, 2 * limit);
    }
  }
}

TEST(BoundedGroupsTest, FewerGroupsThanTheLimitAllStay) {
  constexpr size_t kRows = 100 * STANDARD_VECTOR_SIZE;
  constexpr size_t kDistinct = 9000;
  Rng rng{17};
  std::vector<int64_t> keys(kRows);
  absl::c_generate(keys,
                   [&] { return static_cast<int64_t>(rng() % kDistinct); });
  for (const size_t threads : {1, 4}) {
    for (const size_t chunks_until_cleared : {1000, 5}) {
      const auto kept =
        KeptGroups(keys, 10000, threads, threads, chunks_until_cleared);
      EXPECT_TRUE(kept.bound.empty());
      EXPECT_EQ(kDistinct, Distinct(kept.groups).size());
    }
  }
}

TEST(BoundedGroupsTest,
     ThreadsWithRowsInOrderStopWhenTheyHaveTheLimitTogether) {
  constexpr size_t kVectorsPerThread = 60;
  constexpr size_t kRowsPerThread = kVectorsPerThread * STANDARD_VECTOR_SIZE;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  struct Worker {
    std::unique_ptr<duckdb::GroupedAggregateHashTable> table;
    std::unique_ptr<irs::GroupsInBound> in_bound;
    std::unique_ptr<irs::BoundedGroups> groups;
    size_t vectors = 0;
    bool is_done = false;
  };
  for (const size_t threads : {1, 2, 32, 192}) {
    for (const size_t limit : {10, 1000, 10000, 300000}) {
      for (const size_t rows_per_group : {1, 10}) {
        const size_t needed =
          (limit * rows_per_group - 1) / STANDARD_VECTOR_SIZE + 1;
        if (needed > threads * kVectorsPerThread) {
          continue;
        }
        SCOPED_TRACE(absl::StrCat("threads ", threads, ", limit ", limit, ", ",
                                  rows_per_group, " rows per group"));
        duckdb::GroupLimit group_limit;
        group_limit.limit = limit;
        group_limit.AddColumn(0, duckdb::OrderType::ASCENDING,
                              duckdb::OrderByNullType::NULLS_LAST);
        irs::GroupBound bound{allocator, types, group_limit};
        std::vector<Worker> workers;
        for (size_t i = 0; i != threads; ++i) {
          workers.emplace_back(
            std::make_unique<duckdb::GroupedAggregateHashTable>(
              context, allocator, types),
            std::make_unique<irs::GroupsInBound>(allocator, bound),
            std::make_unique<irs::BoundedGroups>(allocator, bound, threads));
        }
        duckdb::DataChunk chunk;
        chunk.Initialize(allocator, types);
        duckdb::DataChunk payload;
        for (size_t vector = 0; vector != kVectorsPerThread; ++vector) {
          for (size_t i = 0; i != threads; ++i) {
            auto& [table, in_bound, groups, vectors, is_done] = workers[i];
            if (is_done) {
              continue;
            }
            chunk.Reset();
            auto* const data =
              FlatVector::GetDataMutable<int64_t>(chunk.data[0]);
            const size_t row =
              i * kRowsPerThread + vector * STANDARD_VECTOR_SIZE;
            for (size_t j = 0; j != STANDARD_VECTOR_SIZE; ++j) {
              data[j] = static_cast<int64_t>((row + j) / rows_per_group);
            }
            chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
            if (in_bound->Select(chunk, payload) != 0) {
              groups->AddTo(*table, *in_bound, {});
              ++vectors;
            } else {
              is_done = true;
            }
          }
        }
        size_t all_vectors = 0;
        size_t most_vectors = 0;
        for (size_t i = 0; i != threads; ++i) {
          all_vectors += workers[i].vectors;
          most_vectors +=
            std::min(kVectorsPerThread,
                     needed / (i + 1) + std::min<size_t>(needed / 4, 8) + 2);
        }
        const size_t needed_of_first = std::min(needed, kVectorsPerThread);
        EXPECT_GE(workers[0].vectors, needed_of_first);
        EXPECT_LE(workers[0].vectors, needed_of_first + needed / 10 + 1);
        EXPECT_LE(all_vectors, most_vectors);
      }
    }
  }
}

TEST(BoundedGroupsTest, ThreadsThatShareATableKeepAllRowsOfItsGroups) {
  constexpr size_t kThreads = 8;
  constexpr size_t kRows = 400000;
  constexpr size_t kGroups = 30000;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  Rng rng{23};
  std::vector<int64_t> keys(kRows);
  for (auto& key : keys) {
    key = static_cast<int64_t>(rng() % kGroups);
  }
  for (const size_t limit : {100, 9000}) {
    SCOPED_TRACE(limit);
    irs::GroupBound bound{allocator, BoundedTable::kTypes,
                          BoundedTable::FirstKeys(limit)};
    duckdb::GroupedAggregateHashTable table{context, allocator,
                                            BoundedTable::kTypes};
    irs::BoundedGroups groups{allocator, bound, kThreads};
    absl::Mutex mutex;
    OnThreads(kThreads, [&](size_t worker) {
      irs::GroupsInBound in_bound{allocator, bound};
      duckdb::DataChunk chunk;
      chunk.Initialize(allocator, BoundedTable::kTypes);
      duckdb::DataChunk payload;
      VisitChunks(keys, worker, kThreads, [&](auto rows) {
        SetKeys(chunk, rows);
        if (in_bound.Select(chunk, payload) == 0) {
          return;
        }
        const absl::MutexLock lock{&mutex};
        const size_t before = table.GetSinkCount();
        groups.AddTo(table, in_bound, {});
        ASSERT_EQ(in_bound.Count(), table.GetSinkCount() - before);
      });
    });
    groups.Finish(table);
    auto kept =
      Distinct(ValuesOf(*table.GetPartitionedData().GetPartitions()[0],
                        groups.RowsInBound(table), 0));
    auto wanted = Distinct(keys);
    wanted.resize(limit);
    ASSERT_GE(kept.size(), limit);
    kept.resize(limit);
    EXPECT_EQ(wanted, kept);
  }
}

TEST(BoundedGroupsTest, FirstRowsOfGroupsWithTiesInTheFirstKey) {
  constexpr size_t kGroups = 6000;
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT,
                                       LogicalType::BIGINT};
  Rng rng{13};
  for (const int64_t first_keys : {1, 7, 900}) {
    std::vector<int64_t> groups(kGroups);
    absl::c_iota(groups, 0);
    absl::c_shuffle(groups, rng);
    auto wanted = groups;
    absl::c_sort(wanted, [&](int64_t lhs, int64_t rhs) {
      return std::pair{lhs % first_keys, lhs} <
             std::pair{rhs % first_keys, rhs};
    });
    for (const size_t limit : {1, 40, 1000, 2500}) {
      SCOPED_TRACE(absl::StrCat("first keys ", first_keys, ", limit ", limit));
      duckdb::GroupLimit group_limit;
      group_limit.limit = limit;
      for (const size_t column : {0, 1}) {
        group_limit.AddColumn(column, duckdb::OrderType::ASCENDING,
                              duckdb::OrderByNullType::NULLS_LAST);
      }
      irs::GroupBound bound{allocator, types, group_limit};
      irs::GroupsInBound in_bound{allocator, bound};
      irs::BoundedGroups bounded{allocator, bound, 1};
      duckdb::GroupedAggregateHashTable table{context, allocator, types};
      duckdb::DataChunk chunk;
      chunk.Initialize(allocator, types);
      duckdb::DataChunk payload;
      VisitChunks(groups, 0, 1, [&](auto rows) {
        chunk.Reset();
        auto* const firsts = FlatVector::GetDataMutable<int64_t>(chunk.data[0]);
        auto* const seconds =
          FlatVector::GetDataMutable<int64_t>(chunk.data[1]);
        for (size_t i = 0; i != rows.size(); ++i) {
          firsts[i] = rows[i] % first_keys;
          seconds[i] = rows[i];
        }
        chunk.SetChildCardinality(rows.size());
        if (in_bound.Select(chunk, payload) != 0) {
          bounded.AddTo(table, in_bound, {});
        }
      });
      bounded.Finish(table);

      const auto& collection = *table.GetPartitionedData().GetPartitions()[0];
      irs::TrackedVector<duckdb::data_ptr_t> rows(table.Count());
      rows.resize(table.GroupRows(rows.data(), rows.size()));
      irs::GroupBoundFilter{allocator, bound}.Keep(collection, rows);
      EXPECT_LT(rows.size(), table.Count());
      auto first = irs::FirstRows(context, bound, collection, rows);
      ASSERT_EQ(limit, first.size());
      const auto found = ValuesOf(collection, std::move(first), 1);
      EXPECT_TRUE(std::equal(found.begin(), found.end(), wanted.begin()));
    }
  }
}

TEST(BoundedGroupsTest, KeysInTheOrderThatReplacesEveryGroupKept) {
  constexpr size_t kRows = 300000;
  std::vector<int64_t> keys(kRows);
  for (size_t i = 0; i != kRows; ++i) {
    keys[i] = static_cast<int64_t>(kRows - i / 2);
  }
  for (const size_t limit : {1, 100, 5000}) {
    for (const size_t threads : {1, 4}) {
      SCOPED_TRACE(absl::StrCat("limit ", limit, ", threads ", threads));
      const auto kept = KeptGroups(keys, limit, threads, threads, 5);
      const auto groups = Distinct(kept.groups);
      ASSERT_GE(groups.size(), limit);
      for (size_t i = 0; i != limit; ++i) {
        ASSERT_EQ(static_cast<int64_t>(kRows / 2 + 1 + i), groups[i]);
      }
    }
  }
}

}  // namespace
