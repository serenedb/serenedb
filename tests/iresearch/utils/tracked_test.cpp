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
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/enums/memory_tag.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/buffer/memory_budget.hpp>
#include <iresearch/utils/containers/tracked.hpp>
#include <iresearch/utils/tracked.hpp>
#include <utility>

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
  EXPECT_THROW(values.resize(2 * values.size()), duckdb::OutOfMemoryException);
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
                 duckdb::OutOfMemoryException);
    EXPECT_EQ(kMiB, account.Used());
  }
  EXPECT_EQ(0, account.Used());
}

TEST_F(TrackedTest, WithoutABudgetTheServerIsCharged) {
  const auto counted = [] {
    return duckdb::BufferPool::Get().GetTagMemory(duckdb::MemoryTag::ALLOCATOR);
  };
  const auto before = counted();
  {
    const irs::TrackedVector<uint8_t> bytes(kMiB);
    const irs::TrackedVector<Line> lines(kMiB / sizeof(Line));
    EXPECT_EQ(before + bytes.size() + lines.size() * sizeof(Line), counted());
    EXPECT_EQ(0, account.Used());
  }
  EXPECT_EQ(before, counted());
}

}  // namespace
