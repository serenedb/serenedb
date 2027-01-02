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

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <new>
#include <utility>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/string.hpp"
#include "tests/iresearch/test_resources.hpp"

namespace {

constexpr uint64_t kMiB = uint64_t{1} << 20;

struct alignas(64) Line {
  uint64_t words[8];
};

struct TrackedTest : ::testing::Test {
  duckdb::SharedBudget account{duckdb::BufferPool::Get().Root(), 8 * kMiB};
  duckdb::Allocator allocator{&account};
};

TEST_F(TrackedTest, ContainersChargeTheirBudgetAndGiveItBack) {
  {
    irs::TrackedVector<uint64_t> values(kMiB / sizeof(uint64_t), 7, allocator);
    EXPECT_EQ(kMiB, account.Used());
    const auto copy = values;
    EXPECT_EQ(2 * kMiB, account.Used());
    const auto moved = std::move(values);
    EXPECT_EQ(2 * kMiB, account.Used());
    EXPECT_EQ(copy, moved);
    irs::TrackedString text{allocator};
    text.resize(kMiB);
    EXPECT_LE(3 * kMiB, account.Used());
  }
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, ScratchVectorHonorsTheSuppliedBudget) {
  {
    irs::ScratchVector<uint8_t> scratch(kMiB, allocator);
    EXPECT_EQ(kMiB, account.Used());
    EXPECT_THROW(scratch.resize(9 * kMiB), irs::OutOfMemory);
    EXPECT_EQ(kMiB, account.Used());
  }
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, TrackedArraysKeepUniqueArrayAccessAndInitialization) {
  EXPECT_FALSE(irs::MakeTrackedArray<Line>(0, allocator));
  {
    const auto lines = irs::MakeTrackedArray<Line>(2, allocator);
    EXPECT_EQ(2 * sizeof(Line), account.Used());
    EXPECT_EQ(0, reinterpret_cast<uintptr_t>(lines.get()) % alignof(Line));
    EXPECT_EQ(0, lines[1].words[0]);
    lines[1].words[0] = 9;
    EXPECT_EQ(9, lines[1].words[0]);
  }
  EXPECT_EQ(0, account.Used());
  EXPECT_THROW(irs::MakeTrackedArray<Line>(9 * kMiB / sizeof(Line), allocator),
               irs::OutOfMemory);
  EXPECT_THROW(
    irs::MakeTrackedArray<Line>(std::numeric_limits<size_t>::max(), allocator),
    std::bad_array_new_length);
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, TrackedArraysDestroyTheirElementsOnRelease) {
  using Values = irs::TrackedVector<uint64_t>;
  {
    auto arrays = irs::MakeTrackedArrayForOverwrite<Values>(2, allocator);
    arrays[1] = Values(128, 7, allocator);
    EXPECT_EQ(2 * sizeof(Values) + 128 * sizeof(uint64_t), account.Used());
  }
  EXPECT_EQ(0, account.Used());
  struct Failing {
    Failing() { throw std::bad_alloc{}; }
  };
  EXPECT_THROW(irs::MakeTrackedArray<Failing>(2, allocator), std::bad_alloc);
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, DequeChargesBlocksAndReleasesThem) {
  {
    irs::TrackedDeque<uint64_t> queue{allocator};
    queue.resize(kMiB / sizeof(uint64_t));
    EXPECT_GE(account.Used(), kMiB);
  }
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, TokensAndStoredTextUseTheSuppliedAllocator) {
  {
    irs::ValueTokens<irs::TokenLayout::TermsPos> tokens{irs::TokenTraits{},
                                                        allocator};
    constexpr uint32_t kTerms = 4096;
    irs::TokenSink sink;
    sink.Bind(tokens, nullptr);
    sink.BeginValue(1, kTerms);
    for (uint32_t i = 0; i < kTerms; ++i) {
      sink.Emit<irs::TokenLayout::TermsPos>(duckdb::string_t{"a"});
    }
    sink.EndValue();
    sink.Finish();
    ASSERT_EQ(kTerms, tokens.terms().size());
    ASSERT_EQ(kTerms, tokens.pos().size());
    EXPECT_GE(account.Used(),
              kTerms * (sizeof(duckdb::string_t) + sizeof(uint32_t)));
    const auto before = account.Used();
    const irs::bstring text(4096, 1);
    tokens.OnStore(1, text);
    EXPECT_GE(account.Used(), before + text.size());
  }
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, HashTablesChargeTheirBudgetAndGiveItBack) {
  constexpr uint64_t kKeys = 10000;
  {
    using Map = irs::TrackedFlatHashMap<uint64_t, uint64_t>;
    using Set = irs::TrackedFlatHashSet<uint64_t>;
    using Nodes = irs::TrackedNodeHashMap<uint64_t, uint64_t>;
    Map map{Map::allocator_type{allocator}};
    Set set{Set::allocator_type{allocator}};
    Nodes nodes{Nodes::allocator_type{allocator}};
    for (uint64_t key = 0; key != kKeys; ++key) {
      map.try_emplace(key, key);
    }
    const auto of_map = account.Used();
    EXPECT_LE(kKeys * sizeof(Map::value_type), of_map);
    for (uint64_t key = 0; key != kKeys; ++key) {
      set.emplace(key);
    }
    const auto with_set = account.Used();
    EXPECT_LE(of_map + kKeys * sizeof(uint64_t), with_set);
    for (uint64_t key = 0; key != kKeys; ++key) {
      nodes.try_emplace(key, key);
    }
    EXPECT_LE(with_set + kKeys * sizeof(Nodes::value_type), account.Used());
  }
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, ARefusedGrowthLeavesTheContainerAsItWas) {
  irs::TrackedVector<uint64_t> values(4 * kMiB / sizeof(uint64_t), 7,
                                      allocator);
  EXPECT_THROW(values.resize(2 * values.size()), irs::OutOfMemory);
  EXPECT_EQ(4 * kMiB / sizeof(uint64_t), values.size());
  EXPECT_EQ(7, values.back());
  EXPECT_EQ(4 * kMiB, account.Used());
}

TEST_F(TrackedTest, OverAlignedElementsAreAlignedAndCounted) {
  {
    const irs::TrackedVector<Line> lines(kMiB / sizeof(Line), allocator);
    EXPECT_EQ(0, reinterpret_cast<uintptr_t>(lines.data()) % alignof(Line));
    EXPECT_EQ(kMiB, account.Used());
    EXPECT_THROW(irs::AllocateTracked(&account, 16 * kMiB, alignof(Line)),
                 irs::OutOfMemory);
    EXPECT_EQ(kMiB, account.Used());
  }
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, WithoutABudgetTheServerIsCharged) {
  const tests::MemoryLimit limit{5 * kMiB};
  {
    const irs::TrackedVector<uint8_t> bytes(2 * kMiB);
    const irs::TrackedVector<Line> lines(2 * kMiB / sizeof(Line));
    EXPECT_GE(duckdb::BufferPool::Get().GetUsedMemory(),
              bytes.size() + lines.size() * sizeof(Line));
    EXPECT_EQ(0, account.Used());
    EXPECT_THROW(allocator.Allocate(2 * kMiB), irs::OutOfMemory);
    EXPECT_THROW((void)irs::TrackedVector<uint8_t>(2 * kMiB), irs::OutOfMemory);
    EXPECT_THROW((void)irs::TrackedVector<Line>(2 * kMiB / sizeof(Line)),
                 irs::OutOfMemory);
  }
  EXPECT_EQ(4 * kMiB, allocator.Allocate(4 * kMiB).GetSize());
}

}  // namespace
