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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <future>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/heap.hpp>
#include <iresearch/common/owning_string_map.hpp>
#include <iresearch/common/types/column/column_data_allocator.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/buffer/buffer_pool_reservation.hpp>
#include <iresearch/storage/buffer/memory_budget.hpp>
#include <iresearch/storage/buffer/session_memory.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifdef SERENEDB_HAVE_JEMALLOC
#include <jemalloc/jemalloc.h>
#endif

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::BufferPool;
using duckdb::LocalBudget;
using duckdb::MemoryTag;
using duckdb::SharedBudget;
using tests::EvictEverything;
using tests::EvictFor;

constexpr uint64_t kKiB = uint64_t{1} << 10;
constexpr uint64_t kMiB = uint64_t{1} << 20;

class MemoryLimit {
 public:
  explicit MemoryLimit(uint64_t spare) {
    EvictEverything();
    _pool.SetLimit(_pool.GetUsedMemory() + spare, "");
  }
  ~MemoryLimit() { _pool.SetLimit(_before, ""); }

 private:
  BufferPool& _pool = BufferPool::Get();
  uint64_t _before = _pool.GetMaxMemory();
};

struct CachedObject final : duckdb::ObjectCacheEntry {
  explicit CachedObject(uint64_t bytes) : bytes{bytes} {}
  ~CachedObject() final { SDB_PARK_ONCE_ON_FAILURE("test_object_destroy"); }

  duckdb::idx_t GetEstimatedCacheMemory() const final { return bytes; }

  uint64_t bytes;
};

duckdb::BufferManager& Buffers(duckdb::DuckDB& db) {
  return duckdb::BufferManager::GetBufferManager(*db.instance);
}

std::shared_ptr<duckdb::BlockHandle> MakeBlock(duckdb::DuckDB& db,
                                               uint64_t bytes,
                                               bool can_destroy) {
  return Buffers(db)
    .Allocate(MemoryTag::EXTENSION, bytes, can_destroy)
    .GetBlockHandle();
}

class BufferPoolTest : public TestBase {
 protected:
  duckdb::DuckDB Open(std::string_view name) {
    duckdb::DBConfig config;
    config.options.temporary_directory = (test_dir() / name).string();
    return tests::NewInstance(config);
  }
};

TEST(SharedBudgetTest, ChildChargesItsParent) {
  SharedBudget parent{kMiB};
  SharedBudget child{parent, SharedBudget::kUnlimited};
  ASSERT_FALSE(child.TryCharge(kMiB));
  EXPECT_EQ(kMiB, child.Used());
  EXPECT_EQ(kMiB, parent.Used());
  const auto failure = child.TryCharge(1);
  EXPECT_EQ(&parent, failure.full);
  EXPECT_EQ(1, failure.missing);
  EXPECT_EQ(kMiB, child.Used());
  EXPECT_EQ(kMiB, parent.Used());
  child.Free(kMiB);
  EXPECT_EQ(0, child.Used());
  EXPECT_EQ(0, parent.Used());
}

TEST_F(BufferPoolTest, TagsSpanBudgetsWithoutChangingTheirLimits) {
  auto& pool = BufferPool::Get();
  const auto hash = pool.GetTagMemory(MemoryTag::HASH_TABLE);
  const auto columns = pool.GetTagMemory(MemoryTag::COLUMN_DATA);
  SharedBudget root{5 * kMiB};
  SharedBudget first{root, 3 * kMiB};
  SharedBudget second{root, 4 * kMiB};
  pool.Charge(first, MemoryTag::HASH_TABLE, 2 * kMiB);
  pool.Charge(first, MemoryTag::COLUMN_DATA, kMiB);
  EXPECT_EQ(&first, pool.TryCharge(first, MemoryTag::COLUMN_DATA, 1).full);
  EXPECT_FALSE(pool.TryCharge(second, MemoryTag::HASH_TABLE, 2 * kMiB));
  EXPECT_THROW(pool.Charge(second, MemoryTag::COLUMN_DATA, kKiB),
               duckdb::OutOfMemoryException);
  EXPECT_EQ(3 * kMiB, first.Used());
  EXPECT_EQ(2 * kMiB, second.Used());
  EXPECT_EQ(5 * kMiB, root.Used());
  EXPECT_EQ(hash + 4 * kMiB, pool.GetTagMemory(MemoryTag::HASH_TABLE));
  EXPECT_EQ(columns + kMiB, pool.GetTagMemory(MemoryTag::COLUMN_DATA));
  std::jthread release{[&] {
    pool.Free(first, MemoryTag::HASH_TABLE, 2 * kMiB);
    pool.Free(first, MemoryTag::COLUMN_DATA, kMiB);
  }};
  pool.Free(second, MemoryTag::HASH_TABLE, 2 * kMiB);
  release.join();
  EXPECT_EQ(hash, pool.GetTagMemory(MemoryTag::HASH_TABLE));
  EXPECT_EQ(columns, pool.GetTagMemory(MemoryTag::COLUMN_DATA));
  EXPECT_EQ(0, root.Used());
}

TEST(SharedBudgetTest, LimitReductionReturnsTheShortfallAndKeepsTheOldLimit) {
  SharedBudget parent{2 * kMiB};
  SharedBudget child{parent, kMiB};
  ASSERT_FALSE(child.TryCharge(8 * kKiB, 0));
  ASSERT_FALSE(child.TryCharge(4 * kKiB, 1));
  EXPECT_EQ(0, child.Estimate());
  EXPECT_EQ(2 * kKiB, child.TrySetLimit(10 * kKiB));
  EXPECT_EQ(kMiB, child.Limit());
  EXPECT_EQ(12 * kKiB, child.Used());
  child.Free(2 * kKiB, 1);
  EXPECT_EQ(0, child.TrySetLimit(10 * kKiB));
  EXPECT_EQ(10 * kKiB, child.Limit());
  EXPECT_EQ(2 * kMiB, parent.Limit());
  EXPECT_EQ(10 * kKiB, parent.Used());
  child.Free(10 * kKiB);
}

TEST(SharedBudgetTest, OverdrawPassesTheLimitUntilFreed) {
  SharedBudget budget{kMiB};
  budget.Overdraw(2 * kMiB);
  EXPECT_EQ(2 * kMiB, budget.Used());
  EXPECT_EQ(kMiB, budget.TryCharge(0).missing);
  EXPECT_EQ(kMiB + 1, budget.TryCharge(1).missing);
  budget.Free(2 * kMiB);
  EXPECT_FALSE(budget.TryCharge(kMiB));
  EXPECT_EQ(kMiB, budget.Used());
  budget.Free(kMiB);
}

TEST(SharedBudgetTest, SmallChargesAndFreesArePublishedInBatches) {
  SharedBudget budget;
  constexpr auto kBatch = duckdb::SharedCounter::kBatch;
  ASSERT_FALSE(budget.TryCharge(kBatch - 1, 0));
  EXPECT_EQ(0, budget.Estimate());
  ASSERT_FALSE(budget.TryCharge(1, 0));
  EXPECT_EQ(kBatch, budget.Estimate());
  ASSERT_FALSE(budget.TryCharge(kBatch, 1));
  EXPECT_EQ(2 * kBatch, budget.Estimate());
  budget.Free(kBatch - 1, 1);
  EXPECT_EQ(2 * kBatch, budget.Estimate());
  budget.Free(1, 1);
  EXPECT_EQ(kBatch, budget.Estimate());
  budget.Free(kBatch, 0);
  EXPECT_EQ(0, budget.Estimate());
}

TEST(SharedBudgetTest, PendingFreesCanSatisfyALargeCharge) {
  SharedBudget budget{kMiB};
  ASSERT_FALSE(budget.TryCharge(kMiB));
  budget.Free(16 * kKiB, 0);
  budget.Free(16 * kKiB, 1);
  EXPECT_EQ(kMiB, budget.Estimate());
  EXPECT_FALSE(budget.TryCharge(32 * kKiB));
  EXPECT_EQ(kMiB, budget.Used());
  budget.Free(kMiB);
}

TEST(SharedBudgetTest, DeferredChargesStayBelowTwoMiBAcrossAllSlots) {
  SharedBudget root{4 * kMiB};
  SharedBudget child{root, SharedBudget::kUnlimited};
  constexpr auto kSlots = duckdb::SharedCounter::kSlots;
  constexpr auto kPending = duckdb::SharedCounter::kBatch - 1;
  static_assert(kPending * kSlots < 2 * kMiB);
  for (size_t slot = 0; slot < kSlots; ++slot) {
    ASSERT_FALSE(child.TryCharge(kPending, slot));
  }
  EXPECT_EQ(0, root.Estimate());
  ASSERT_FALSE(child.TryCharge(root.Limit()));
  EXPECT_EQ(root.Limit(), root.Estimate());
  const auto failure = child.TryCharge(1);
  EXPECT_EQ(&root, failure.full);
  EXPECT_EQ(kPending * kSlots + 1, failure.missing);
  EXPECT_EQ(root.Limit() + kPending * kSlots, root.Used());
  EXPECT_EQ(root.Used(), child.Used());
  child.Free(root.Used());
  EXPECT_EQ(0, root.Used());
  EXPECT_EQ(0, child.Used());
}

TEST(SharedBudgetTest, DeferredChargesRespectOverdrawAndLimitChanges) {
  SharedBudget budget{kMiB};
  ASSERT_FALSE(budget.TryCharge(kKiB));
  budget.Overdraw(kMiB);
  EXPECT_EQ(2 * kKiB, budget.TryCharge(kKiB).missing);
  EXPECT_EQ(SharedBudget::kUnlimited,
            budget.TryCharge(SharedBudget::kUnlimited).missing);
  budget.Free(kMiB);
  ASSERT_FALSE(budget.TryCharge(kKiB));
  ASSERT_EQ(0, budget.TrySetLimit(3 * kKiB));
  EXPECT_EQ(kKiB, budget.TryCharge(2 * kKiB).missing);
  EXPECT_FALSE(budget.TryCharge(kKiB));
  EXPECT_EQ(3 * kKiB, budget.Used());
  budget.Free(3 * kKiB);
}

TEST(SharedBudgetTest, TheEstimateNeverWrapsBelowZero) {
  SharedBudget budget;
  for (int i = 0; i != 40; ++i) {
    ASSERT_FALSE(budget.TryCharge(kKiB, 0));
  }
  budget.Free(40 * kKiB);
  EXPECT_EQ(0, budget.Estimate());
  EXPECT_EQ(0, budget.Used());
  EXPECT_EQ(0, budget.Estimate());
}

TEST(SharedBudgetTest, ConcurrentChargesStayWithinTheLimit) {
  constexpr size_t kThreads = 4;
  constexpr size_t kRounds = 2000;
  constexpr uint64_t kCharge = 5 * kMiB;
  SharedBudget budget{8 * kMiB};
  uint64_t most = 0;
  std::barrier sync{static_cast<ptrdiff_t>(kThreads),
                    [&]() noexcept { most = std::max(most, budget.Used()); }};
  {
    std::vector<std::jthread> threads;
    for (size_t i = 0; i != kThreads; ++i) {
      threads.emplace_back([&] {
        for (size_t round = 0; round != kRounds; ++round) {
          sync.arrive_and_wait();
          const bool charged = !budget.TryCharge(kCharge);
          sync.arrive_and_wait();
          if (charged) {
            budget.Free(kCharge);
          }
        }
      });
    }
  }
  EXPECT_EQ(kCharge, most);
  EXPECT_EQ(0, budget.Used());
}

TEST(LocalBudgetTest, GrowsItsReserveByWhatItHoldsUpToAStep) {
  constexpr auto kTag = MemoryTag::EXTENSION;
  auto& pool = BufferPool::Get();
  const auto tagged = pool.GetTagMemory(kTag);
  SharedBudget account;
  {
    LocalBudget budget{account, kTag};
    budget.Charge(kMiB / 8);
    EXPECT_EQ(kMiB / 8, account.Used());
    budget.Charge(1);
    EXPECT_EQ(kMiB / 4, account.Used());
    budget.Charge(31 * kMiB / 8);
    EXPECT_EQ(4 * kMiB + 1, account.Used());
    budget.Charge(1);
    EXPECT_EQ(5 * kMiB + 1, account.Used());
    EXPECT_EQ(tagged + 5 * kMiB + 1, pool.GetTagMemory(kTag));
    budget.Free(4 * kMiB + 2);
  }
  EXPECT_EQ(0, account.Used());
  EXPECT_EQ(tagged, pool.GetTagMemory(kTag));
}

TEST(LocalBudgetTest, TakesOnlyItsShortfallAtTheLimit) {
  SharedBudget account{2 * kMiB};
  {
    LocalBudget budget{account, MemoryTag::EXTENSION};
    budget.Charge(3 * kMiB / 2);
    budget.Charge(kMiB / 2);
    EXPECT_EQ(2 * kMiB, account.Used());
    EXPECT_THROW(budget.Charge(1), duckdb::OutOfMemoryException);
    EXPECT_EQ(2 * kMiB, account.Used());
    budget.Free(2 * kMiB);
  }
  EXPECT_EQ(0, account.Used());
}

TEST(LocalBudgetTest, GivesBackItsSpareOnTrimAndPastTwoSteps) {
  SharedBudget account;
  {
    LocalBudget budget{account, MemoryTag::EXTENSION};
    budget.Charge(2 * kMiB);
    budget.Free(2 * kMiB);
    EXPECT_EQ(2 * kMiB, account.Used());
    budget.Trim();
    EXPECT_EQ(0, account.Used());
    budget.Charge(3 * kMiB);
    budget.Free(3 * kMiB);
    EXPECT_EQ(0, account.Used());
  }
  EXPECT_EQ(0, account.Used());
}

TEST(LocalBudgetTest, ChargesItsSpareWithoutAskingTheParent) {
  SharedBudget account{kMiB};
  {
    LocalBudget budget{account, MemoryTag::EXTENSION};
    budget.Charge(kMiB);
    budget.Trim();
    EXPECT_EQ(kMiB, account.Used());
    budget.Free(kMiB / 2);
    budget.Charge(kMiB / 4);
    EXPECT_EQ(kMiB, account.Used());
    auto& same = budget;
    budget = std::move(same);
    budget.Trim();
    EXPECT_EQ(3 * kMiB / 4, account.Used());
    budget.Free(3 * kMiB / 4);
  }
  EXPECT_EQ(0, account.Used());
}

TEST(LocalBudgetTest, AMovedBudgetTakesOverWhatItHolds) {
  SharedBudget account;
  {
    LocalBudget moved{account, MemoryTag::EXTENSION};
    moved.Charge(kMiB);
    moved.Free(kMiB);
    {
      LocalBudget budget{account, MemoryTag::EXTENSION};
      budget.Charge(3 * kMiB);
      moved = std::move(budget);
    }
    EXPECT_EQ(3 * kMiB, account.Used());
    LocalBudget taken{std::move(moved)};
    EXPECT_EQ(3 * kMiB, account.Used());
    taken.Free(3 * kMiB);
  }
  EXPECT_EQ(0, account.Used());
}

#ifdef SERENEDB_HAVE_JEMALLOC
TEST_F(BufferPoolTest, ThreadFlushResetsThePeakOnlyAboveTheThreshold) {
  const auto peak = [] {
    uint64_t bytes = 0;
    size_t size = sizeof(bytes);
    EXPECT_EQ(0, mallctl("thread.peak.read", &bytes, &size, nullptr, 0));
    return bytes;
  };
  duckdb::Heap::ThreadIdle();
  auto data = duckdb::Allocator::DefaultAllocator().Allocate(kMiB);
  duckdb::Heap::ThreadFlush(true, 0, 1);
  EXPECT_GE(peak(), kMiB);
  duckdb::Heap::ThreadFlush(false, std::numeric_limits<uint64_t>::max(), 1);
  EXPECT_GE(peak(), kMiB);
  duckdb::Heap::ThreadFlush(false, 0, 1);
  EXPECT_EQ(0, peak());
}
#endif

TEST(OwningStringMapTest, InsertionPathsShareOneOwnedKey) {
  static_assert(!std::is_copy_constructible_v<duckdb::OwningStringMap<int>>);
  SharedBudget budget;
  duckdb::Allocator allocator{&budget};
  const duckdb::string_t key{"a key longer than the inline capacity"};
  const auto check = [&](auto& map) {
    EXPECT_TRUE(map.emplace({key, 42}).second);
    EXPECT_FALSE(map.insert({key, 43}).second);
    EXPECT_EQ(42, map[key]);
    EXPECT_EQ(0, map["short"]);
    EXPECT_EQ(key.GetSize(), budget.Used());
    map.clear();
    EXPECT_EQ(0, budget.Used());
    EXPECT_EQ(0, map.erase(key));
  };
  duckdb::OwningStringMap<int> hashed{allocator};
  duckdb::OrderedOwningStringMap<int> ordered{allocator};
  check(hashed);
  check(ordered);
  duckdb::ArenaAllocator arena{allocator};
  duckdb::AllocatorBase& base = arena;
  duckdb::OwningStringMap<int> arena_map{base};
  arena_map[key] = 123;
  EXPECT_EQ(1, arena_map.erase(key));
  EXPECT_EQ(arena.AllocationSize(), budget.Used());
}

TEST(OwningStringMapTest, FailedInsertionReturnsTheCopiedKey) {
  struct Value {
    Value() { throw std::bad_alloc(); }
  };
  SharedBudget budget;
  duckdb::Allocator allocator{&budget};
  duckdb::OrderedOwningStringMap<Value> map{allocator};
  const duckdb::string_t key{"a key longer than the inline capacity"};
  EXPECT_THROW((void)map[key], std::bad_alloc);
  EXPECT_TRUE(map.empty());
  EXPECT_EQ(0, budget.Used());
}

TEST(AllocatorTest, ZeroSizeReallocationKeepsTheOriginalBufferOnFailure) {
  SharedBudget budget;
  duckdb::Allocator counted{&budget};
  for (auto* allocator : {&counted, &duckdb::Allocator::DefaultAllocator()}) {
    auto data = allocator->Allocate(kKiB);
    data.get()[0] = 42;
    EXPECT_THROW(data.Reallocate(0), duckdb::InternalException);
    EXPECT_EQ(kKiB, data.GetSize());
    EXPECT_EQ(42, data.get()[0]);
  }
  EXPECT_EQ(0, budget.Used());
}

TEST(AllocatorTest, AnArrayWhoseSizeOverflowsIsRefused) {
  EXPECT_THROW(duckdb::AllocateArray<std::string_view>(
                 std::numeric_limits<duckdb::idx_t>::max()),
               std::bad_array_new_length);
}

TEST_F(BufferPoolTest, OnlyTheBufferAllocatorIsCounted) {
  auto& pool = BufferPool::Get();
  constexpr auto kTag = MemoryTag::ALLOCATOR;
  const auto pooled = pool.GetUsedMemory();
  const auto tagged = pool.GetTagMemory(kTag);

  auto& uncounted = duckdb::Allocator::DefaultAllocator();
  auto plain = uncounted.Allocate(kMiB);
  plain.Reallocate(2 * kMiB);
  EXPECT_EQ(pooled, pool.GetUsedMemory());
  EXPECT_EQ(nullptr, uncounted.Budget());

  auto& counted = duckdb::BufferAllocator::Get();
  EXPECT_EQ(&pool.Root(), counted.Budget());
  auto data = counted.Allocate(kMiB);
  EXPECT_EQ(tagged + kMiB, pool.GetTagMemory(kTag));
  EXPECT_EQ(pooled + kMiB, pool.GetUsedMemory());
  data.Reallocate(2 * kMiB);
  EXPECT_EQ(tagged + 2 * kMiB, pool.GetTagMemory(kTag));
  data.Reallocate(kMiB / 2);
  EXPECT_EQ(tagged + kMiB / 2, pool.GetTagMemory(kTag));
  data.Reset();
  EXPECT_EQ(tagged, pool.GetTagMemory(kTag));
  EXPECT_EQ(pooled, pool.GetUsedMemory());
}

TEST_F(BufferPoolTest, ARefusedAllocationChangesNothing) {
  const MemoryLimit limit{4 * kMiB};
  auto& pool = BufferPool::Get();
  auto& allocator = duckdb::BufferAllocator::Get();
  const auto used = pool.GetUsedMemory();
  EXPECT_THROW(allocator.AllocateData(8 * kMiB), duckdb::OutOfMemoryException);
  EXPECT_EQ(used, pool.GetUsedMemory());

  auto data = allocator.Allocate(2 * kMiB);
  data.get()[0] = 42;
  EXPECT_THROW(data.Reallocate(8 * kMiB), duckdb::OutOfMemoryException);
  EXPECT_EQ(2 * kMiB, data.GetSize());
  EXPECT_EQ(42, data.get()[0]);
  EXPECT_EQ(used + 2 * kMiB, pool.GetUsedMemory());

  EXPECT_THROW(allocator.AllocateData(duckdb::Allocator::MAXIMUM_ALLOC_SIZE),
               duckdb::InternalException);
  EXPECT_EQ(used + 2 * kMiB, pool.GetUsedMemory());
}

#ifdef SDB_FAULT_INJECTION
TEST_F(BufferPoolTest, AFailedMallocGivesBackItsCharge) {
  auto& pool = BufferPool::Get();
  const auto tagged = pool.GetTagMemory(MemoryTag::ALLOCATOR);
  SharedBudget account;
  duckdb::Allocator allocator{&account};
  auto data = allocator.Allocate(kKiB);
  data.get()[0] = 42;
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm("unpooled_allocation_failure"));
  EXPECT_THROW(data.Reallocate(2 * kKiB), duckdb::OutOfMemoryException);
  EXPECT_EQ(kKiB, data.GetSize());
  EXPECT_EQ(42, data.get()[0]);
  EXPECT_EQ(kKiB, account.Used());
  EXPECT_EQ(tagged + kKiB, pool.GetTagMemory(MemoryTag::ALLOCATOR));
  data.Reset();
  EXPECT_THROW(allocator.Allocate(kKiB), duckdb::OutOfMemoryException);
  EXPECT_EQ(0, account.Used());
  EXPECT_EQ(tagged, pool.GetTagMemory(MemoryTag::ALLOCATOR));
}
#endif

TEST_F(BufferPoolTest, DatabasesShareOneLimit) {
  auto first = Open("first");
  auto second = Open("second");
  const MemoryLimit limit{16 * kMiB};
  auto& pool = BufferPool::Get();
  auto& allocator = pool.GetBufferAllocator();
  EXPECT_EQ(&allocator, &duckdb::BufferAllocator::Get());
  EXPECT_EQ(allocator.Budget(), Buffers(first).GetBufferAllocator().Budget());
  EXPECT_EQ(allocator.Budget(), Buffers(second).GetBufferAllocator().Budget());
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  for (int i = 0; i != 8; ++i) {
    blocks.push_back(MakeBlock(first, kMiB, i % 2 == 0));
  }
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle cached{*first.instance};
  cache.Put(cached, "cached", std::make_shared<CachedObject>(4 * kMiB));
  const auto evicted = [&] {
    return absl::c_count_if(blocks, [](const auto& block) {
      return block->GetMemory().IsUnloaded();
    });
  };
  ASSERT_EQ(0, evicted());

  const auto pin = Buffers(second).Allocate(MemoryTag::EXTENSION, 6 * kMiB);
  EXPECT_LT(0, evicted());
  EXPECT_LE(pool.GetUsedMemory(), pool.GetMaxMemory());
  EXPECT_NE(nullptr, cache.Get<CachedObject>(cached, "cached"));

  const auto data = duckdb::BufferAllocator::Get().Allocate(9 * kMiB);
  EXPECT_EQ(8, evicted());
  EXPECT_EQ(nullptr, cache.Get<CachedObject>(cached, "cached"));
  EXPECT_LE(pool.GetUsedMemory(), pool.GetMaxMemory());
}

TEST_F(BufferPoolTest, LoweringTheLimitReclaimsBeforeRetrying) {
  auto db = Open("db");
  const MemoryLimit limit{8 * kMiB};
  auto& pool = BufferPool::Get();
  const auto pinned = pool.GetBufferAllocator().Allocate(2 * kMiB);
  const auto target = pool.GetUsedMemory();
  auto block = MakeBlock(db, kMiB, true);
  ASSERT_FALSE(block->GetMemory().IsUnloaded());
  pool.SetLimit(target, "");
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_EQ(target, pool.GetMaxMemory());
  EXPECT_THROW(pool.SetLimit(kMiB, ""), duckdb::OutOfMemoryException);
  EXPECT_EQ(target, pool.GetMaxMemory());
}

TEST_F(BufferPoolTest, AnOpenedDatabaseKeepsTheLimitItDoesNotSet) {
  auto& pool = BufferPool::Get();
  auto first = Open("first");
  const auto before = pool.GetMaxMemory();
  absl::Cleanup restore = [&] { pool.SetLimit(before, ""); };
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore_cache =
    [&cache, old = cache.ExplicitMaxMemory()] { cache.SetMaxMemory(old); };
  cache.SetAutomaticMaxMemory(before);

  duckdb::DBConfig config;
  config.options.maximum_memory = pool.GetUsedMemory() + 4096 * kMiB;
  const auto limit = config.options.maximum_memory;
  {
    auto second = tests::NewInstance(config);
    EXPECT_EQ(limit, pool.GetMaxMemory());
    EXPECT_EQ(duckdb::GlobalObjectCache::DefaultMaxMemory(limit),
              cache.GetMaxMemory());
  }
  auto third = Open("third");
  EXPECT_EQ(limit, pool.GetMaxMemory());
  EXPECT_EQ(
    limit, duckdb::DBConfig::GetConfig(*third.instance).options.maximum_memory);
  EXPECT_EQ(duckdb::GlobalObjectCache::DefaultMaxMemory(limit),
            cache.GetMaxMemory());

  duckdb::DBConfig refused;
  refused.options.maximum_memory = 1;
  const auto pinned = duckdb::BufferAllocator::Get().Allocate(kMiB);
  EXPECT_THROW(tests::NewInstance(refused), duckdb::OutOfMemoryException);
  EXPECT_EQ(limit, pool.GetMaxMemory());
}

TEST_F(BufferPoolTest, FailedOpenDoesNotPublishPoolSettings) {
  auto db = Open("existing");
  auto& pool = BufferPool::Get();
  const auto memory = pool.GetMaxMemory();
  const auto flush = pool.GetAllocatorBulkDeallocationFlushThreshold();
  const auto external = pool.GetExternalFileCacheMinMemory();
  duckdb::DBConfig config;
  config.options.maximum_memory = pool.GetUsedMemory() + 1024 * kMiB;
  config.options.allocator_bulk_deallocation_flush_threshold = 17;
  config.options.external_file_cache_min_memory = 23;
  config.options.block_allocator_size = std::numeric_limits<uint64_t>::max();
  EXPECT_THROW(tests::NewInstance(config), duckdb::InvalidInputException);
  EXPECT_EQ(memory, pool.GetMaxMemory());
  EXPECT_EQ(flush, pool.GetAllocatorBulkDeallocationFlushThreshold());
  EXPECT_EQ(external, pool.GetExternalFileCacheMinMemory());
}

TEST_F(BufferPoolTest, OnlyLiveAllocatorSettingsChangeThePool) {
  auto db = Open("live");
  const MemoryLimit limit{64 * kMiB};
  auto& pool = BufferPool::Get();
  const auto maximum = pool.GetMaxMemory();
  const auto threshold = pool.GetAllocatorBulkDeallocationFlushThreshold();
  const auto cache_min = pool.GetExternalFileCacheMinMemory();
  duckdb::DBConfig config;
  config.SetOptionByName("block_allocator_memory", duckdb::Value{"50%"});
  EXPECT_EQ(maximum / 2, config.options.block_allocator_size);
  config.SetOptionByName("memory_limit", duckdb::Value{"16MiB"});
  config.SetOptionByName("block_allocator_memory", duckdb::Value{"25%"});
  EXPECT_EQ(4 * kMiB, config.options.block_allocator_size);
  config.SetOptionByName("allocator_bulk_deallocation_flush_threshold",
                         duckdb::Value{"1MiB"});
  config.SetOptionByName("external_file_cache_min_memory",
                         duckdb::Value{"2MiB"});
  EXPECT_EQ(kMiB, config.options.allocator_bulk_deallocation_flush_threshold);
  EXPECT_EQ(2 * kMiB, config.options.external_file_cache_min_memory);
  config.ResetOption(nullptr,
                     *duckdb::DBConfig::GetOptionByName("memory_limit"));
  EXPECT_EQ(duckdb::DBConfigOptions().maximum_memory,
            config.options.maximum_memory);
  EXPECT_EQ(maximum, pool.GetMaxMemory());
  EXPECT_EQ(threshold, pool.GetAllocatorBulkDeallocationFlushThreshold());
  EXPECT_EQ(cache_min, pool.GetExternalFileCacheMinMemory());

  duckdb::Connection live{db};
  ASSERT_FALSE(
    live
      .Query("SET GLOBAL allocator_bulk_deallocation_flush_threshold = '1MiB'")
      ->HasError());
  ASSERT_FALSE(live.Query("SET GLOBAL external_file_cache_min_memory = '2MiB'")
                 ->HasError());
  EXPECT_EQ(kMiB, pool.GetAllocatorBulkDeallocationFlushThreshold());
  EXPECT_EQ(2 * kMiB, pool.GetExternalFileCacheMinMemory());
  ASSERT_FALSE(
    live.Query("RESET GLOBAL allocator_bulk_deallocation_flush_threshold")
      ->HasError());
  ASSERT_FALSE(
    live.Query("RESET GLOBAL external_file_cache_min_memory")->HasError());
  EXPECT_EQ(threshold, pool.GetAllocatorBulkDeallocationFlushThreshold());
  EXPECT_EQ(cache_min, pool.GetExternalFileCacheMinMemory());
}

TEST_F(BufferPoolTest, AClosedDatabaseLeavesNothingInTheObjectCache) {
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto used = BufferPool::Get().GetUsedMemory();
  const auto cached = cache.GetCurrentMemory();
  auto kept = Open("kept");
  const duckdb::GlobalObjectCache::Handle first{*kept.instance};
  cache.Put(first, "same", std::make_shared<CachedObject>(kMiB));
  std::weak_ptr<CachedObject> dropped;
  {
    auto closed = Open("closed");
    const duckdb::GlobalObjectCache::Handle second{*closed.instance};
    auto object = std::make_shared<CachedObject>(2 * kMiB);
    dropped = object;
    cache.Put(second, "same", std::move(object));
    cache.Put(second, "path", std::make_shared<CachedObject>(kMiB));
    cache.Put(first, "path", std::make_shared<CachedObject>(kMiB / 2));
    EXPECT_EQ(kMiB, cache.Get<CachedObject>(first, "same")->bytes);
    EXPECT_EQ(2 * kMiB, cache.Get<CachedObject>(second, "same")->bytes);
    EXPECT_EQ(kMiB, cache.Get<CachedObject>(second, "path")->bytes);
    EXPECT_EQ(kMiB / 2, cache.Get<CachedObject>(first, "path")->bytes);
    EXPECT_EQ(cached + 9 * kMiB / 2, cache.GetCurrentMemory());
  }
  EXPECT_TRUE(dropped.expired());
  EXPECT_EQ(kMiB, cache.Get<CachedObject>(first, "same")->bytes);
  EXPECT_EQ(kMiB / 2, cache.Get<CachedObject>(first, "path")->bytes);
  EXPECT_EQ(cached + 3 * kMiB / 2, cache.GetCurrentMemory());
  EXPECT_LE(used + 3 * kMiB / 2, BufferPool::Get().GetUsedMemory());
}

TEST_F(BufferPoolTest, CacheKeysAreScopedByObjectType) {
  struct Other final : duckdb::ObjectCacheEntry {
    duckdb::idx_t GetEstimatedCacheMemory() const final { return kKiB; }
  };

  auto db = Open("db");
  const duckdb::GlobalObjectCache::Handle instance{*db.instance};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto entries = cache.GetEntryCount(instance);
  const auto bytes = cache.GetCurrentMemory();
  const auto other = std::make_shared<Other>();
  cache.Put(instance, "same", other);
  EXPECT_FALSE(cache.Get<CachedObject>(instance, "same"));
  cache.Put(instance, "same", std::make_shared<CachedObject>(kKiB));
  const auto replacement = std::make_shared<CachedObject>(2 * kKiB);
  cache.Put(instance, "same", replacement);
  EXPECT_EQ(replacement, cache.Get<CachedObject>(instance, "same"));
  EXPECT_EQ(other, cache.Get<Other>(instance, "same"));
  EXPECT_EQ(entries + 2, cache.GetEntryCount(instance));
  EXPECT_EQ(bytes + 3 * kKiB, cache.GetCurrentMemory());

  cache.Delete<CachedObject>(instance, "same");
  EXPECT_FALSE(cache.Get<CachedObject>(instance, "same"));
  EXPECT_EQ(other, cache.Get<Other>(instance, "same"));
  EXPECT_EQ(entries + 1, cache.GetEntryCount(instance));
  EXPECT_EQ(bytes + kKiB, cache.GetCurrentMemory());
}

TEST_F(BufferPoolTest, CacheAdmissionUsesTheRoomLeftInTheTargetCache) {
  auto db = Open("db");
  auto other = Open("other");
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(4 * kKiB);
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  cache.Put(target, "cached", std::make_shared<CachedObject>(kKiB));
  cache.Put(duckdb::GlobalObjectCache::Handle{*other.instance}, "other",
            std::make_shared<CachedObject>(2 * kKiB));
  EXPECT_TRUE(cache.CanAdmit(target, kKiB, true));
  EXPECT_FALSE(cache.CanAdmit(target, kKiB + 1, true));
  EXPECT_TRUE(cache.CanAdmit(target, 3 * kKiB));
  EXPECT_FALSE(cache.CanAdmit(target, 3 * kKiB + 1));
  EXPECT_FALSE(cache.CanAdmit(target, std::numeric_limits<uint64_t>::max()));
  EXPECT_FALSE(cache.CanAdmit(duckdb::GlobalObjectCache::Handle{}, 1));
  cache.SetMaxMemory(0);
  EXPECT_FALSE(cache.CanAdmit(target, 1));
  cache.Put(target, "disabled", std::make_shared<CachedObject>(kKiB));
  EXPECT_EQ(0, cache.GetEntryCount(target));
}

TEST_F(BufferPoolTest, EvictionReleasesOnlyTheCachesOwnership) {
  auto db = Open("db");
  auto& cache = duckdb::GlobalObjectCache::Get();
  const MemoryLimit limit{kMiB};
  auto& root = BufferPool::Get().Root();
  const auto before = root.Used();
  auto held = std::make_shared<CachedObject>(kMiB);
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  cache.Put(target, "held", held);
  EXPECT_EQ(before + kMiB, root.Used());
  cache.Delete<CachedObject>(target, "held");
  EXPECT_EQ(0, cache.GetCurrentMemory());
  EXPECT_EQ(before + kMiB, root.Used());
  cache.Put(target, "refused", std::make_shared<CachedObject>(kKiB));
  EXPECT_FALSE(cache.Get<CachedObject>(target, "refused"));
  held.reset();
  EXPECT_EQ(before, root.Used());
  cache.Put(target, "fits", std::make_shared<CachedObject>(kMiB));
  EXPECT_TRUE(cache.Get<CachedObject>(target, "fits"));
}

TEST_F(BufferPoolTest, CacheInsertEvictsTheLocalLruFirst) {
  auto first = Open("first");
  auto second = Open("second");
  auto third = Open("third");
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(3 * kMiB);
  const duckdb::GlobalObjectCache::Handle other{*first.instance};
  const duckdb::GlobalObjectCache::Handle local{*second.instance};
  cache.Put(other, "oldest", std::make_shared<CachedObject>(kMiB));
  cache.Put(local, "a", std::make_shared<CachedObject>(kMiB));
  cache.Put(local, "b", std::make_shared<CachedObject>(kMiB));
  const auto held = cache.Get<CachedObject>(local, "a");
  ASSERT_NE(nullptr, held);
  cache.Put(local, "c", std::make_shared<CachedObject>(kMiB));
  EXPECT_FALSE(cache.Get<CachedObject>(local, "b"));
  EXPECT_EQ(held, cache.Get<CachedObject>(local, "a"));
  EXPECT_TRUE(cache.Get<CachedObject>(other, "oldest"));
  EXPECT_EQ(3 * kMiB, cache.GetCurrentMemory());

  cache.Put(local, "c", std::make_shared<CachedObject>(2 * kMiB));
  EXPECT_FALSE(cache.Get<CachedObject>(local, "a"));
  EXPECT_EQ(kMiB, held->bytes);
  EXPECT_EQ(2 * kMiB, cache.Get<CachedObject>(local, "c")->bytes);
  EXPECT_EQ(3 * kMiB, cache.GetCurrentMemory());
  cache.Delete<CachedObject>(local, "c");
  EXPECT_EQ(kMiB, cache.GetCurrentMemory());

  const duckdb::GlobalObjectCache::Handle empty{*third.instance};
  cache.Put(empty, "new", std::make_shared<CachedObject>(3 * kMiB));
  EXPECT_FALSE(cache.Get<CachedObject>(other, "oldest"));
  EXPECT_TRUE(cache.Get<CachedObject>(empty, "new"));
  cache.Put(empty, "large", std::make_shared<CachedObject>(4 * kMiB));
  EXPECT_FALSE(cache.Get<CachedObject>(empty, "large"));
  EXPECT_EQ(3 * kMiB, cache.GetCurrentMemory());
  cache.SetMaxMemory(kMiB);
  EXPECT_EQ(0, cache.GetCurrentMemory());
}

TEST_F(BufferPoolTest, CacheInsertTakesRoomFromTheFullestCache) {
  auto first = Open("first");
  auto second = Open("second");
  auto third = Open("third");
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(7 * kMiB);
  const duckdb::GlobalObjectCache::Handle small{*first.instance};
  const duckdb::GlobalObjectCache::Handle full{*second.instance};
  const duckdb::GlobalObjectCache::Handle growing{*third.instance};
  cache.Put(small, "small", std::make_shared<CachedObject>(kMiB));
  for (int i = 0; i != 6; ++i) {
    cache.Put(full, absl::StrCat(i), std::make_shared<CachedObject>(kMiB));
  }
  for (int i = 0; i != 6; ++i) {
    cache.Put(growing, absl::StrCat(i), std::make_shared<CachedObject>(kMiB));
    EXPECT_EQ(7 * kMiB, cache.GetCurrentMemory());
  }
  EXPECT_TRUE(cache.Get<CachedObject>(small, "small"));
  EXPECT_EQ(3, cache.GetEntryCount(full));
  EXPECT_EQ(3, cache.GetEntryCount(growing));
  EXPECT_FALSE(cache.Get<CachedObject>(full, "2"));
  EXPECT_TRUE(cache.Get<CachedObject>(full, "3"));
  EXPECT_FALSE(cache.Get<CachedObject>(growing, "2"));
  EXPECT_TRUE(cache.Get<CachedObject>(growing, "5"));
}

TEST_F(BufferPoolTest, CacheAdmissionEvictsUnpinnedBlocks) {
  auto db = Open("db");
  const MemoryLimit limit{4 * kMiB};
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  for (int i = 0; i != 3; ++i) {
    blocks.push_back(MakeBlock(db, kMiB, true));
  }
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  cache.Put(target, "cached", std::make_shared<CachedObject>(2 * kMiB));
  EXPECT_TRUE(cache.Get<CachedObject>(target, "cached"));
  EXPECT_TRUE(absl::c_any_of(
    blocks, [](const auto& block) { return block->GetMemory().IsUnloaded(); }));
}

TEST_F(BufferPoolTest, MemoryPressureKeepsCachedObjectsInUse) {
  auto first = Open("first");
  auto second = Open("second");
  auto& cache = duckdb::GlobalObjectCache::Get();
  const MemoryLimit limit{4 * kMiB};
  const duckdb::GlobalObjectCache::Handle local{*first.instance};
  const duckdb::GlobalObjectCache::Handle other{*second.instance};
  cache.Put(local, "held", std::make_shared<CachedObject>(2 * kMiB));
  const auto held = cache.Get<CachedObject>(local, "held");
  cache.Put(other, "idle", std::make_shared<CachedObject>(kMiB));
  cache.Put(local, "new", std::make_shared<CachedObject>(2 * kMiB));
  EXPECT_EQ(held, cache.Get<CachedObject>(local, "held"));
  EXPECT_FALSE(cache.Get<CachedObject>(other, "idle"));
  EXPECT_TRUE(cache.Get<CachedObject>(local, "new"));
}

TEST_F(BufferPoolTest, TheCacheTakesOnlyObjectsThePoolCanHold) {
  struct Unaccounted final : duckdb::ObjectCacheEntry {
    explicit Unaccounted(uint64_t bytes) : bytes{bytes} {}

    duckdb::idx_t GetEstimatedCacheMemory() const final { return 1; }
    duckdb::idx_t UnaccountedMemory() const final { return bytes; }

    uint64_t bytes;
  };

  auto db = Open("db");
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  EXPECT_FALSE(cache.CanAdmit(target, 0));
  cache.Put(target, "null", std::shared_ptr<CachedObject>{});
  cache.Put(target, "empty", std::make_shared<CachedObject>(0));
  cache.Put(
    target, "huge",
    std::make_shared<Unaccounted>(BufferPool::Get().GetMaxMemory() + 1));
  EXPECT_EQ(0, cache.GetEntryCount(target));
}

TEST_F(BufferPoolTest, AnObjectCachedUnderTwoKeysIsChargedOnce) {
  auto db = Open("db");
  auto& cache = duckdb::GlobalObjectCache::Get();
  auto& pool = BufferPool::Get();
  const auto before = pool.GetTagMemory(MemoryTag::OBJECT_CACHE);
  const auto object = std::make_shared<CachedObject>(kMiB);
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  cache.Put(target, "first", object);
  cache.Put(target, "second", object);
  EXPECT_EQ(object, cache.Get<CachedObject>(target, "first"));
  EXPECT_EQ(object, cache.Get<CachedObject>(target, "second"));
  EXPECT_EQ(before + kMiB, pool.GetTagMemory(MemoryTag::OBJECT_CACHE));
}

TEST_F(BufferPoolTest, AHandleOutlivingItsDatabaseFindsAndKeepsNothing) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  duckdb::GlobalObjectCache::Handle handle;
  {
    auto db = Open("db");
    handle = duckdb::GlobalObjectCache::Handle{*db.instance};
  }
  EXPECT_FALSE(cache.Get<std::string>(handle));
  EXPECT_THROW(cache.GetOrCreate<std::string>(handle),
               duckdb::ConnectionException);
  cache.Put(handle, "late", std::make_shared<CachedObject>(kKiB));
  EXPECT_EQ(0, cache.GetEntryCount(handle));
}

TEST_F(BufferPoolTest, AnExplicitCacheSizeOutlastsMemoryLimitChanges) {
  auto db = Open("db");
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(3 * kMiB);
  {
    const MemoryLimit limit{64 * kMiB};
    EXPECT_EQ(3 * kMiB, cache.GetMaxMemory());
  }
  EXPECT_EQ(3 * kMiB, cache.ExplicitMaxMemory());
  cache.SetMaxMemory(std::optional<duckdb::idx_t>{2 * kMiB});
  EXPECT_EQ(2 * kMiB, cache.GetMaxMemory());
}

TEST_F(BufferPoolTest, AnObjectThatCannotMakeRoomIsNotCached) {
  auto db = Open("db");
  EvictEverything();
  Buffers(db).SetSwapLimit(0);
  const MemoryLimit limit{2 * kMiB};
  auto block = MakeBlock(db, 3 * kMiB / 2, false);
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  cache.Put(target, "dropped", std::make_shared<CachedObject>(kMiB));
  EXPECT_FALSE(cache.Get<CachedObject>(target, "dropped"));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, ATemporaryFileErrorFailsTheReclaim) {
  const auto file = test_dir() / "file";
  std::ofstream{file} << "not a directory";
  duckdb::DBConfig config;
  config.options.temporary_directory = (file / "tmp").string();
  auto db = tests::NewInstance(config);
  EvictEverything();
  auto block = MakeBlock(db, kMiB, false);
  try {
    EvictFor(kMiB);
    ADD_FAILURE() << "the reclaim succeeded";
  } catch (const duckdb::OutOfMemoryException& e) {
    EXPECT_TRUE(absl::StrContains(e.what(), "failed to free")) << e.what();
  }
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, ABufferLargerThanTheLimitIsRefusedAndASmallOneEvicts) {
  auto db = Open("db");
  auto& pool = BufferPool::Get();
  EXPECT_THROW(MakeBlock(db, pool.GetMaxMemory() + 1, true),
               duckdb::OutOfMemoryException);
  const MemoryLimit limit{2 * kMiB};
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  while (pool.GetMaxMemory() - pool.GetUsedMemory() > 128 * kKiB) {
    blocks.push_back(MakeBlock(db, 64 * kKiB, true));
  }
  const auto room = pool.GetMaxMemory() - pool.GetUsedMemory();
  const auto small = Buffers(db).RegisterSmallMemory(
    duckdb::QueryContext(), MemoryTag::EXTENSION, room + 64 * kKiB);
  EXPECT_TRUE(absl::c_any_of(
    blocks, [](const auto& block) { return block->GetMemory().IsUnloaded(); }));
}

TEST_F(BufferPoolTest, ASessionAllocationEvictsItsDatabaseCacheFirst) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  auto first = Open("first");
  auto second = Open("second");
  duckdb::Connection con{second};
  auto& session = duckdb::BufferManager::GetBufferManager(*con.context);
  auto& blocks = Buffers(second).GetTemporaryBlockManager();
  const MemoryLimit limit{4 * kMiB};
  const duckdb::GlobalObjectCache::Handle other{*first.instance};
  const duckdb::GlobalObjectCache::Handle local{*second.instance};
  cache.Put(other, "other", std::make_shared<CachedObject>(2 * kMiB));
  cache.Put(local, "local", std::make_shared<CachedObject>(2 * kMiB));
  const auto pin = session.Allocate(MemoryTag::EXTENSION, &blocks);
  EXPECT_FALSE(cache.Get<CachedObject>(local, "local"));
  EXPECT_TRUE(cache.Get<CachedObject>(other, "other"));
}

TEST_F(BufferPoolTest, ASessionLimitCapsOnlyItsSession) {
  auto db = Open("db");
  duckdb::Connection limited{db};
  duckdb::Connection other{db};
  auto& context = *limited.context;
  auto& pool = BufferPool::Get();
  const auto before = pool.GetUsedMemory();
  EXPECT_FALSE(context.memory_limit.Memory());
  context.memory_limit.Set(3 * kMiB);
  const auto& budget = context.memory_limit.Memory()->budget;
  auto& buffers = duckdb::BufferManager::GetBufferManager(context);
  EXPECT_EQ(3 * kMiB, buffers.GetMaxMemory());
  EXPECT_EQ(3 * kMiB, buffers.GetOperatorMemoryLimit());
  EXPECT_LT(
    3 * kMiB,
    duckdb::BufferManager::GetBufferManager(*other.context).GetMaxMemory());

  auto plain = duckdb::Allocator::Get(context).Allocate(kMiB);
  auto pooled = duckdb::BufferAllocator::Get(context).Allocate(kMiB);
  const auto small = buffers.RegisterSmallMemory(64 * kKiB);
  EXPECT_EQ(2 * kMiB + 64 * kKiB, budget.Used());
  EXPECT_EQ(budget.Used(), buffers.GetUsedMemory());
  EXPECT_EQ(before + budget.Used(), pool.GetUsedMemory());
  try {
    duckdb::BufferAllocator::Get(context).Allocate(kMiB);
    ADD_FAILURE() << "the session passed its limit";
  } catch (const duckdb::OutOfMemoryException& e) {
    EXPECT_TRUE(absl::StrContains(e.what(), "3.0 MiB used by this session"))
      << e.what();
  }
  EXPECT_EQ(
    8 * kMiB,
    duckdb::BufferAllocator::Get(*other.context).Allocate(8 * kMiB).GetSize());

  context.memory_limit.Set(SharedBudget::kUnlimited);
  EXPECT_FALSE(context.memory_limit.Memory());
  EXPECT_EQ(pool.GetMaxMemory(), buffers.GetMaxMemory());
  EXPECT_EQ(8 * kMiB,
            duckdb::BufferAllocator::Get(context).Allocate(8 * kMiB).GetSize());
  plain.Reset();
  pooled.Reset();
  EXPECT_EQ(64 * kKiB, budget.Used());
}

TEST_F(BufferPoolTest, ALimitAboveTheServersLeavesTheServerLimit) {
  auto db = Open("db");
  duckdb::Connection con{db};
  const MemoryLimit limit{4 * kMiB};
  auto& pool = BufferPool::Get();
  con.context->memory_limit.Set(2 * pool.GetMaxMemory());
  EXPECT_EQ(
    pool.GetMaxMemory(),
    duckdb::BufferManager::GetBufferManager(*con.context).GetMaxMemory());
  try {
    duckdb::BufferAllocator::Get(*con.context)
      .Allocate(pool.GetMaxMemory() + 1);
    ADD_FAILURE() << "the session passed the server's limit";
  } catch (const duckdb::OutOfMemoryException& e) {
    EXPECT_FALSE(absl::StrContains(e.what(), "by this session")) << e.what();
  }
  EXPECT_EQ(0, con.context->memory_limit.Memory()->budget.Used());
}

TEST_F(BufferPoolTest, AFullSessionEvictsOnlyItsOwnBlocks) {
  auto db = Open("db");
  duckdb::Connection con{db};
  duckdb::Connection other{db};
  other.context->memory_limit.Set(16 * kMiB);
  con.context->memory_limit.Set(4 * kMiB);
  const auto& budget = con.context->memory_limit.Memory()->budget;
  const auto allocate = [](duckdb::Connection& target, uint64_t bytes) {
    return duckdb::BufferManager::GetBufferManager(*target.context)
      .Allocate(MemoryTag::EXTENSION, bytes, false);
  };
  const auto shared = MakeBlock(db, kMiB, false);
  const auto foreign = allocate(other, kMiB).GetBlockHandle();
  auto first = allocate(con, 2 * kMiB).GetBlockHandle();
  const auto pinned = allocate(con, kMiB);
  const auto second = allocate(con, 2 * kMiB).GetBlockHandle();
  EXPECT_TRUE(first->GetMemory().IsUnloaded());
  EXPECT_TRUE(first->GetMemory().HasTemporaryFile());
  EXPECT_FALSE(second->GetMemory().IsUnloaded());
  EXPECT_FALSE(pinned.GetBlockHandle()->GetMemory().IsUnloaded());
  EXPECT_FALSE(shared->GetMemory().IsUnloaded());
  EXPECT_FALSE(foreign->GetMemory().IsUnloaded());
  EXPECT_GE(4 * kMiB, budget.Used());

  const auto reloaded = Buffers(db).Pin(first);
  EXPECT_TRUE(second->GetMemory().IsUnloaded());
  EXPECT_FALSE(foreign->GetMemory().IsUnloaded());
  EXPECT_LE(3 * kMiB, budget.Used());
  EXPECT_GE(4 * kMiB, budget.Used());
  EXPECT_THROW(allocate(con, 2 * kMiB), duckdb::OutOfMemoryException);
  EXPECT_THROW(allocate(con, 5 * kMiB), duckdb::OutOfMemoryException);
}

TEST_F(BufferPoolTest, AFullServerEvictsTheBlocksOfASession) {
  auto db = Open("db");
  duckdb::Connection con{db};
  con.context->memory_limit.Set(kMiB * kMiB);
  const auto block = duckdb::BufferManager::GetBufferManager(*con.context)
                       .Allocate(MemoryTag::EXTENSION, kMiB, false)
                       .GetBlockHandle();
  EvictFor(kMiB);
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_EQ(0, con.context->memory_limit.Memory()->budget.Used());
}

TEST_F(BufferPoolTest, ALowerSessionLimitAppliesToTheNextAllocation) {
  auto db = Open("db");
  duckdb::Connection con{db};
  auto& context = *con.context;
  context.memory_limit.Set(8 * kMiB);
  auto held = duckdb::BufferAllocator::Get(context).Allocate(4 * kMiB);
  context.memory_limit.Set(2 * kMiB);
  EXPECT_THROW(duckdb::BufferAllocator::Get(context).Allocate(kMiB),
               duckdb::OutOfMemoryException);
  held.Reset();
  EXPECT_EQ(kMiB,
            duckdb::BufferAllocator::Get(context).Allocate(kMiB).GetSize());
}

TEST_F(BufferPoolTest, MemoryOfAClosedSessionKeepsItsBudgetUntilItIsFreed) {
  auto db = Open("db");
  const auto open = [&] {
    auto con = std::make_unique<duckdb::Connection>(db);
    con->context->memory_limit.Set(2 * kMiB);
    return con;
  };
  auto con = open();
  const auto* memory = con->context->memory_limit.Memory();
  auto data = duckdb::BufferAllocator::Get(*con->context).Allocate(kMiB);
  auto block = duckdb::BufferManager::GetBufferManager(*con->context)
                 .Allocate(MemoryTag::EXTENSION, 512 * kKiB, false)
                 .GetBlockHandle();
  con.reset();
  data.Reallocate(4 * kMiB);
  EXPECT_LT(4 * kMiB, memory->budget.Used());

  std::vector<std::unique_ptr<duckdb::Connection>> sessions;
  const auto reused = [&] {
    sessions.clear();
    for (int i = 0; i < 64; ++i) {
      sessions.push_back(open());
      if (sessions.back()->context->memory_limit.Memory() == memory) {
        return true;
      }
    }
    return false;
  };
  EXPECT_FALSE(reused());
  data.Reset();
  EvictEverything();
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_EQ(0, memory->budget.Used());
  EXPECT_FALSE(reused());
  block.reset();
  EXPECT_TRUE(reused());
  EXPECT_EQ(2 * kMiB, memory->budget.Limit());
}

TEST_F(BufferPoolTest, AnotherDatabaseAppliesItsExplicitPoolSettings) {
  auto first = Open("first");
  auto& pool = BufferPool::Get();
  const absl::Cleanup restore =
    [&pool, flush = pool.GetAllocatorBulkDeallocationFlushThreshold()] {
      pool.SetAllocatorBulkDeallocationFlushThreshold(flush);
      pool.SetExternalFileCacheMinMemory(
        duckdb::DBConfigOptions().external_file_cache_min_memory);
    };
  duckdb::DBConfig config;
  config.options.allocator_bulk_deallocation_flush_threshold = 17 * kMiB;
  config.options.external_file_cache_min_memory = 23 * kMiB;
  auto second = tests::NewInstance(config);
  EXPECT_EQ(17 * kMiB, pool.GetAllocatorBulkDeallocationFlushThreshold());
  EXPECT_EQ(23 * kMiB, pool.GetExternalFileCacheMinMemory());
}

TEST_F(BufferPoolTest, ADatabaseWithoutTemporaryDirectoryListsNoFiles) {
  duckdb::DBConfig config;
  config.options.use_temporary_directory = false;
  auto db = tests::NewInstance(config);
  EXPECT_TRUE(Buffers(db).GetTemporaryFiles().empty());
}

TEST_F(BufferPoolTest, RemovedObjectsCanAccessTheCacheDuringDestruction) {
  struct Observed final : duckdb::ObjectCacheEntry {
    Observed(duckdb::DatabaseInstance& db, std::vector<size_t>& counts)
      : db{db}, counts{counts} {}

    ~Observed() final {
      counts.push_back(duckdb::GlobalObjectCache::Get().GetEntryCount(
        duckdb::GlobalObjectCache::Handle{db}));
    }

    duckdb::idx_t GetEstimatedCacheMemory() const final { return kKiB; }

    duckdb::DatabaseInstance& db;
    std::vector<size_t>& counts;
  };

  std::vector<size_t> counts;
  {
    auto db = Open("db");
    EvictEverything();
    auto& cache = duckdb::GlobalObjectCache::Get();
    const duckdb::GlobalObjectCache::Handle target{*db.instance};
    const auto put = [&] {
      cache.Put(target, "key",
                std::make_shared<Observed>(*db.instance, counts));
    };
    put();
    put();
    cache.Delete<Observed>(target, "key");
    cache.Delete<Observed>(target, "key");
    put();
    EXPECT_EQ(kKiB, cache.EvictToReduceMemory(kKiB, target));
    put();
  }
  EXPECT_EQ((std::vector<size_t>{1, 0, 0, 0}), counts);
}

TEST_F(BufferPoolTest, MemoryPressureStartsWithTheRequestingDatabase) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  auto first = Open("first");
  auto second = Open("second");
  const duckdb::GlobalObjectCache::Handle other{*first.instance};
  const duckdb::GlobalObjectCache::Handle local{*second.instance};
  const MemoryLimit limit{5 * kMiB};
  cache.Put(other, "other", std::make_shared<CachedObject>(2 * kMiB));
  cache.Put(local, "local", std::make_shared<CachedObject>(2 * kMiB));
  {
    const auto pin = Buffers(second).Allocate(MemoryTag::EXTENSION, 2 * kMiB);
    EXPECT_FALSE(cache.Get<CachedObject>(local, "local"));
    EXPECT_TRUE(cache.Get<CachedObject>(other, "other"));
  }
  cache.Put(local, "local", std::make_shared<CachedObject>(2 * kMiB));
  auto& allocator = duckdb::BufferAllocator::Get(*second.instance);
  EXPECT_EQ(&duckdb::BufferAllocator::Get(), &allocator);
  auto data = allocator.Allocate(2 * kMiB);
  EXPECT_EQ(2 * kMiB, cache.GetCurrentMemory());
  data.Reallocate(kMiB / 2);
  cache.Put(local, "local", std::make_shared<CachedObject>(2 * kMiB));
  cache.Put(other, "other", std::make_shared<CachedObject>(2 * kMiB));
  EXPECT_EQ(4 * kMiB, cache.GetCurrentMemory());
  data.Reallocate(2 * kMiB);
  EXPECT_EQ(2 * kMiB, cache.GetCurrentMemory());
}

TEST_F(BufferPoolTest, AllocatedDataRetainsItsBudgetWithoutTheAllocator) {
  auto& root = BufferPool::Get().Root();
  const auto before = root.Used();
  SharedBudget child{root, 2 * kMiB};
  duckdb::AllocatedData data;
  {
    duckdb::Allocator allocator{&child};
    data = allocator.Allocate(kMiB);
  }
  duckdb::AllocatedData moved{std::move(data)};
  EXPECT_FALSE(data.IsAccounted());
  moved.Reallocate(2 * kMiB);
  EXPECT_EQ(2 * kMiB, child.Used());
  EXPECT_EQ(before + 2 * kMiB, root.Used());
  EXPECT_THROW(moved.Reallocate(3 * kMiB), duckdb::OutOfMemoryException);
  EXPECT_EQ(2 * kMiB, moved.GetSize());
  moved.Reset();
  EXPECT_EQ(0, child.Used());
  EXPECT_EQ(before, root.Used());
}

TEST_F(BufferPoolTest, AllocatedDataCanOutliveItsRequestingDatabase) {
  duckdb::AllocatedData plain;
  duckdb::AllocatedData pooled;
  {
    auto db = Open("db");
    duckdb::Connection connection{db};
    auto& context = *connection.context;
    plain = duckdb::Allocator::Get(std::as_const(context)).Allocate(kKiB);
    pooled = duckdb::BufferAllocator::Get(context).Allocate(kMiB);
    plain.get()[0] = pooled.get()[0] = 42;
  }
  for (auto* data : {&plain, &pooled}) {
    data->Reallocate(2 * data->GetSize());
    EXPECT_EQ(42, data->get()[0]);
  }
}

TEST_F(BufferPoolTest, ConcurrentCreatorsReturnTheSamePersistentObject) {
  struct Entry {
    Entry() = default;
    explicit Entry(std::atomic<int>& built) { ++built; }
  };

  auto db = Open("db");
  auto& cache = duckdb::GlobalObjectCache::Get();
  std::barrier<> ready{2};
  std::atomic<int> built{0};
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  const auto create = [&] {
    ready.arrive_and_wait();
    return cache.GetOrCreate<Entry>(target, {}, built);
  };
  auto concurrent = std::async(std::launch::async, create);
  const auto entry = create();
  ASSERT_NE(nullptr, entry);
  EXPECT_EQ(entry, concurrent.get());
  EXPECT_EQ(1, built);
  EXPECT_EQ(entry, cache.Get<Entry>(target));
  EXPECT_EQ(entry, cache.GetOrCreate<Entry>(target));
}

TEST_F(BufferPoolTest, PersistentObjectsSurviveEvictionUntilDatabaseClose) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  auto other = Open("other");
  std::weak_ptr<std::string> object;
  {
    auto db = Open("db");
    const duckdb::GlobalObjectCache::Handle instance{*db.instance};
    EvictEverything();
    const auto bytes = cache.GetCurrentMemory();
    const auto entries = cache.GetEntryCount(instance);
    object = cache.GetOrCreate<std::string>(instance, "same", "value");
    EXPECT_FALSE(cache.Get<std::string>(
      duckdb::GlobalObjectCache::Handle{*other.instance}, "same"));
    EXPECT_FALSE(cache.Get<std::string>(instance, "different"));
    EXPECT_FALSE(cache.Get<int>(instance, "same"));
    const auto number = cache.GetOrCreate<int>(instance, "same", 42);
    ASSERT_NE(nullptr, number);
    EXPECT_EQ(42, *number);
    EXPECT_EQ(bytes, cache.GetCurrentMemory());
    EXPECT_EQ(entries, cache.GetEntryCount(instance));

    cache.Put(instance, "same", std::make_shared<CachedObject>(kKiB));
    EXPECT_EQ(kKiB, cache.EvictToReduceMemory(kKiB, instance));
    EXPECT_FALSE(cache.Get<CachedObject>(instance, "same"));
    ASSERT_FALSE(object.expired());
    EXPECT_EQ(object.lock(), cache.Get<std::string>(instance, "same"));
    EXPECT_EQ("value",
              *cache.GetOrCreate<std::string>(instance, "same", "new"));
    EXPECT_EQ(number, cache.Get<int>(instance, "same"));
  }
  EXPECT_TRUE(object.expired());
}

TEST_F(BufferPoolTest, DatabasesDoNotShareParquetKeysOrMetadata) {
  auto first = Open("first");
  std::optional<duckdb::DuckDB> second = Open("second");
  duckdb::Connection one{first};
  std::optional<duckdb::Connection> two{std::in_place, *second};
  const auto run = [](duckdb::Connection& connection, const std::string& sql) {
    auto result = connection.Query(sql);
    return result->HasError() ? result->GetError()
                              : result->Collection().GetValue(0, 0).ToString();
  };
  const auto encrypted = (test_dir() / "encrypted.parquet").string();
  const auto read_encrypted =
    absl::StrCat("SELECT i FROM read_parquet('", encrypted,
                 "', encryption_config = {footer_key: 'shared_name'})");
  ASSERT_FALSE(
    one.Query("PRAGMA add_parquet_key('shared_name', '0123456789112345')")
      ->HasError());
  ASSERT_EQ("1",
            run(one, absl::StrCat(
                       "COPY (SELECT 42 AS i) TO '", encrypted,
                       "' (ENCRYPTION_CONFIG {footer_key: 'shared_name'})")));
  EXPECT_EQ("42", run(one, read_encrypted));
  EXPECT_TRUE(absl::StrContains(run(*two, read_encrypted),
                                "No key with name \"shared_name\" exists"));

  for (auto* connection : {&one, &*two}) {
    ASSERT_FALSE(
      connection->Query("SET parquet_metadata_cache = true")->HasError());
  }
  const auto path = (test_dir() / "shared.parquet").string();
  const auto count =
    absl::StrCat("SELECT count(*) FROM read_parquet('", path, "')");
  ASSERT_EQ("3",
            run(one, absl::StrCat("COPY (FROM range(3)) TO '", path, "'")));
  const auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle one_cache{*first.instance};
  const auto entries = cache.GetEntryCount(one_cache);
  const auto others =
    cache.GetEntryCount(duckdb::GlobalObjectCache::Handle{*second->instance});
  EXPECT_EQ("3", run(one, count));
  EXPECT_EQ(entries + 1, cache.GetEntryCount(one_cache));
  EXPECT_EQ("3", run(*two, count));
  EXPECT_EQ(
    others + 1,
    cache.GetEntryCount(duckdb::GlobalObjectCache::Handle{*second->instance}));
  two.reset();
  second.reset();
  EXPECT_EQ(entries + 1, cache.GetEntryCount(one_cache));
  EXPECT_EQ("3", run(one, count));
}

TEST_F(BufferPoolTest, ReservationFollowsItsBudgetAcrossMovesAndThreads) {
  auto& pool = BufferPool::Get();
  const auto before = pool.GetUsedMemory();
  const auto hashes = pool.GetTagMemory(MemoryTag::HASH_TABLE);
  const auto columns = pool.GetTagMemory(MemoryTag::COLUMN_DATA);
  SharedBudget child{pool.Root(), 2 * kMiB};
  duckdb::BufferPoolReservation source{&child, MemoryTag::HASH_TABLE};
  source.Resize(kMiB);
  duckdb::BufferPoolReservation target{pool.GetBufferAllocator().Budget(),
                                       MemoryTag::COLUMN_DATA};
  target.Resize(kMiB);
  auto& same = target;
  target = std::move(same);
  EXPECT_EQ(kMiB, target.Size());
  target = std::move(source);
  EXPECT_FALSE(source);
  EXPECT_EQ(0, source.Size());
  EXPECT_EQ(columns, pool.GetTagMemory(MemoryTag::COLUMN_DATA));
  EXPECT_EQ(hashes + kMiB, pool.GetTagMemory(MemoryTag::HASH_TABLE));
  EXPECT_EQ(before + kMiB, pool.GetUsedMemory());
  EXPECT_THROW(target.Resize(3 * kMiB), duckdb::OutOfMemoryException);
  EXPECT_EQ(kMiB, target.Size());
  EXPECT_EQ(kMiB, child.Used());
  std::jthread worker{[reservation = std::move(target), &child]() mutable {
    reservation.Resize(2 * kMiB);
    EXPECT_EQ(2 * kMiB, child.Used());
    reservation.Resize(kMiB / 2);
    EXPECT_EQ(kMiB / 2, child.Used());
  }};
  worker.join();
  EXPECT_EQ(0, child.Used());
  EXPECT_EQ(before, pool.GetUsedMemory());
  EXPECT_EQ(hashes, pool.GetTagMemory(MemoryTag::HASH_TABLE));
}

TEST_F(BufferPoolTest, AbandoningAPreparedLoadReturnsItsReservation) {
  auto db = Open("db");
  auto& buffers = Buffers(db);
  auto handle =
    buffers.RegisterUnloadedMemory(kMiB, duckdb::DestroyBufferUpon::EVICTION);
  auto& memory = handle->GetMemory();
  const auto before = buffers.GetUsedMemory();
  {
    auto load = buffers.PrepareLoad(memory, kMiB);
    EXPECT_EQ(memory.GetMemoryUsage(), load.reservation.Size());
    EXPECT_EQ(before + load.reservation.Size(), buffers.GetUsedMemory());
  }
  EXPECT_EQ(before, buffers.GetUsedMemory());
  EXPECT_TRUE(memory.IsUnloaded());
}

TEST_F(BufferPoolTest, ABlockGivesUpItsContentsWithItsHandle) {
  auto& pool = BufferPool::Get();
  const auto used = pool.GetUsedMemory();
  std::shared_ptr<duckdb::BlockMemory> loaded;
  std::shared_ptr<duckdb::BlockMemory> spilled;
  std::shared_ptr<duckdb::BlockMemory> orphan;
  {
    auto db = Open("db");
    auto block = MakeBlock(db, kMiB, true);
    loaded = block->GetMemory().shared_from_this();
    EXPECT_LT(used, pool.GetUsedMemory());
    block.reset();
    EXPECT_TRUE(loaded->IsUnloaded());
    EXPECT_EQ(nullptr, loaded->GetBuffer());
    EXPECT_EQ(used, pool.GetUsedMemory());

    block = MakeBlock(db, kMiB, false);
    spilled = block->GetMemory().shared_from_this();
    {
      auto lock = spilled->GetLock();
      spilled->Unload(lock);
    }
    EXPECT_TRUE(spilled->HasTemporaryFile());
    EXPECT_EQ(1, Buffers(db).GetTemporaryFiles().size());
    block.reset();
    EXPECT_FALSE(spilled->HasTemporaryFile());
    EXPECT_EQ(0, Buffers(db).GetTemporaryFiles().size());

    block = MakeBlock(db, kMiB, false);
    orphan = block->GetMemory().shared_from_this();
    auto pin = Buffers(db).Pin(block);
    block.reset();
    EXPECT_FALSE(orphan->IsUnloaded());
    EXPECT_FALSE(orphan->IsUnpinnedAndLoaded());
    EXPECT_LT(used, pool.GetUsedMemory());
    pin = {};
    EXPECT_TRUE(orphan->IsUnloaded());
    EXPECT_EQ(used, pool.GetUsedMemory());
  }
  for (auto& memory : {loaded, spilled, orphan}) {
    auto lock = memory->GetLock();
    EXPECT_FALSE(memory->CanUnload());
  }
}

TEST_F(BufferPoolTest, MemoryAndSpillStatisticsCoverTheSameDatabases) {
  auto first = Open("first");
  auto second = Open("second");
  EvictEverything();
  const auto tag = static_cast<size_t>(MemoryTag::EXTENSION);
  const auto before = Buffers(second).GetMemoryUsageInfo()[tag];
  auto block = MakeBlock(first, kMiB, false);
  {
    auto& memory = block->GetMemory();
    auto lock = memory.GetLock();
    memory.Unload(lock);
  }
  const auto local = Buffers(first).GetMemoryUsageInfo()[tag];
  const auto remote = Buffers(second).GetMemoryUsageInfo()[tag];
  EXPECT_GT(remote.evicted_data, before.evicted_data);
  EXPECT_EQ(local.evicted_data, remote.evicted_data);
  EXPECT_EQ(local.temporary_writes, remote.temporary_writes);
  EXPECT_EQ(local.size, remote.size);
  block.reset();
  EXPECT_EQ(before.evicted_data,
            Buffers(second).GetMemoryUsageInfo()[tag].evicted_data);
}

TEST_F(BufferPoolTest, SpillFailureFallsBackToAnotherDatabaseCache) {
  auto full = Open("full");
  auto other = Open("other");
  EvictEverything();
  Buffers(full).SetSwapLimit(0);
  auto block = MakeBlock(full, kMiB, false);
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*other.instance};
  cache.Put(target, "other", std::make_shared<CachedObject>(kMiB));
  EXPECT_THROW(EvictFor(kMiB, target), duckdb::OutOfMemoryException);
  EXPECT_FALSE(cache.Get<CachedObject>(target, "other"));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, DatabasesCloseWhileAnotherEvictsTheirBlocks) {
  constexpr int kRounds = 40;
  constexpr int kEvictors = 4;
  auto evicting = Open("evicting");
  const MemoryLimit limit{32 * kMiB};
  std::atomic_bool stop = false;
  std::atomic_uint64_t allocated = 0;
  std::vector<std::jthread> evictors;
  for (int i = 0; i != kEvictors; ++i) {
    evictors.emplace_back([&] {
      while (!stop) {
        try {
          const auto data =
            duckdb::BufferAllocator::Get().Allocate(4 * kMiB + 1);
          const auto pin =
            Buffers(evicting).Allocate(MemoryTag::EXTENSION, 2 * kMiB);
          ++allocated;
        } catch (const duckdb::OutOfMemoryException&) {
        }
      }
    });
  }
  absl::Cleanup finish = [&] { stop = true; };
  for (int round = 0; round != kRounds; ++round) {
    auto db = Open(absl::StrCat("closing", round));
    auto& buffers = Buffers(db);
    std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
    for (int i = 0; i != 24; ++i) {
      try {
        if (i % 3 != 2) {
          blocks.push_back(MakeBlock(db, kMiB / 2, i % 3 == 0));
          continue;
        }
        auto block = buffers.RegisterUnloadedMemory(
          kMiB / 2, duckdb::DestroyBufferUpon::KEEP_COPY);
        auto& memory = block->GetMemory();
        const auto pin =
          buffers.CompleteLoad(memory, buffers.PrepareLoad(memory, kMiB / 2));
        blocks.push_back(std::move(block));
      } catch (const duckdb::OutOfMemoryException&) {
      }
      duckdb::GlobalObjectCache::Get().Put(
        duckdb::GlobalObjectCache::Handle{*db.instance},
        absl::StrCat("closing", i), std::make_shared<CachedObject>(kMiB / 4));
    }
  }
  std::move(finish).Invoke();
  evictors.clear();
  EXPECT_LT(0, allocated);
  EXPECT_LE(BufferPool::Get().GetUsedMemory(),
            BufferPool::Get().GetMaxMemory());
}

TEST_F(BufferPoolTest, ParallelAllocationsStayWithinTheLimit) {
  constexpr size_t kThreads = 8;
  constexpr size_t kRounds = 500;
  const MemoryLimit limit{8 * kMiB};
  auto& pool = BufferPool::Get();
  std::atomic_uint64_t failed_rounds = 0;
  std::atomic_uint64_t succeeded = 0;
  std::atomic_bool exceeded = false;
  std::barrier sync{static_cast<ptrdiff_t>(kThreads), [&]() noexcept {
                      failed_rounds += succeeded.exchange(0) == 0;
                    }};
  {
    std::vector<std::jthread> threads;
    for (size_t i = 0; i != kThreads; ++i) {
      threads.emplace_back([&] {
        for (size_t round = 0; round != kRounds; ++round) {
          duckdb::AllocatedData data;
          try {
            data = duckdb::BufferAllocator::Get().Allocate(5 * kMiB);
            ++succeeded;
          } catch (const duckdb::OutOfMemoryException&) {
          }
          if (pool.GetUsedMemory() > pool.GetMaxMemory()) {
            exceeded = true;
          }
          sync.arrive_and_wait();
        }
      });
    }
  }
  EXPECT_EQ(0, failed_rounds);
  EXPECT_FALSE(exceeded);
}

TEST_F(BufferPoolTest, MemoryOfACachedObjectServesAllThreads) {
  constexpr size_t kThreads = 4;
  constexpr size_t kRounds = 5000;
  constexpr uint64_t kObject = 255 * kMiB;
  auto db = Open("db");
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  const MemoryLimit limit{kObject + kMiB};
  std::atomic_uint64_t refused = 0;
  {
    std::vector<std::jthread> threads;
    for (size_t i = 0; i != kThreads; ++i) {
      threads.emplace_back([&] {
        for (size_t round = 0; round != kRounds; ++round) {
          cache.Put(target, "object", std::make_shared<CachedObject>(kObject));
          try {
            duckdb::BufferAllocator::Get().Allocate(kMiB);
          } catch (const duckdb::OutOfMemoryException&) {
            ++refused;
          }
        }
      });
    }
  }
  EXPECT_EQ(0, refused);
}

TEST_F(BufferPoolTest, ParallelAllocationsThatCannotFitFail) {
  constexpr size_t kThreads = 4;
  constexpr size_t kRounds = 100;
  auto db = Open("db");
  const MemoryLimit limit{24 * kMiB};
  const auto pin = Buffers(db).Allocate(MemoryTag::EXTENSION, 16 * kMiB, false);
  std::atomic_uint64_t refused = 0;
  {
    std::vector<std::jthread> threads;
    for (size_t i = 0; i != kThreads; ++i) {
      threads.emplace_back([&] {
        for (size_t round = 0; round != kRounds; ++round) {
          try {
            duckdb::BufferAllocator::Get().Allocate(16 * kMiB);
          } catch (const duckdb::OutOfMemoryException&) {
            ++refused;
          }
        }
      });
    }
  }
  EXPECT_EQ(kThreads * kRounds, refused);
}

#ifdef SDB_FAULT_INJECTION
constexpr std::string_view kBeforeWrite = "block_unload_before_temporary_write";

void AwaitParked(std::string_view point = kBeforeWrite) {
  while (!duckdb::FaultPoints::Disarm(absl::StrCat(point, ":parked"))) {
    std::this_thread::yield();
  }
}

void ReleaseParked(std::string_view point = kBeforeWrite) {
  EXPECT_TRUE(duckdb::FaultPoints::Arm(absl::StrCat(point, ":release")));
}

template<typename T>
bool Waits(std::future<T>& future) {
  return future.wait_for(std::chrono::milliseconds(200)) ==
         std::future_status::timeout;
}

TEST(SharedBudgetTest, SmallChargeCannotSpendCapacityTakenByALargeCharge) {
  constexpr std::string_view kPoint = "budget_before_small_charge";
  constexpr uint64_t kLimit = 4 * kMiB;
  SharedBudget budget{kLimit};
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kPoint));
  auto small =
    std::async(std::launch::async, [&] { return budget.TryCharge(kKiB); });
  AwaitParked(kPoint);
  const auto failure = budget.TryCharge(kLimit);
  ReleaseParked(kPoint);
  EXPECT_EQ(kKiB, small.get().missing);
  ASSERT_FALSE(failure);
  EXPECT_EQ(kLimit, budget.Used());
  budget.Free(kLimit);
  EXPECT_EQ(0, budget.Used());
}

TEST(SharedBudgetTest, AConcurrentLimitReductionIncludesPendingCharges) {
  constexpr std::string_view kPoint = "budget_before_small_charge";
  SharedBudget budget{4 * kMiB};
  ASSERT_FALSE(budget.TryCharge(kKiB));
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kPoint));
  auto small =
    std::async(std::launch::async, [&] { return budget.TryCharge(kKiB); });
  AwaitParked(kPoint);
  EXPECT_EQ(0, budget.TrySetLimit(kKiB));
  ReleaseParked(kPoint);
  EXPECT_EQ(kKiB, small.get().missing);
  EXPECT_EQ(kKiB, budget.Used());
  budget.Free(kKiB);
}

TEST_F(BufferPoolTest, DatabaseCloseWaitsForEvictedParquetMetadata) {
  constexpr std::string_view point = "object_cache_before_destroy";
  std::optional<duckdb::DuckDB> db = Open("closing");
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*db->instance};
  const auto path = (test_dir() / "evicted.parquet").string();
  {
    duckdb::Connection connection{*db};
    ASSERT_FALSE(
      connection.Query("SET parquet_metadata_cache = true")->HasError());
    ASSERT_FALSE(
      connection.Query(absl::StrCat("COPY (FROM range(3)) TO '", path, "'"))
        ->HasError());
    ASSERT_FALSE(
      connection
        .Query(absl::StrCat("SELECT * FROM read_parquet('", path, "')"))
        ->HasError());
  }
  ASSERT_GT(cache.GetEntryCount(target), 0);
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(point));
  auto eviction = std::async(std::launch::async, [&] {
    return cache.EvictToReduceMemory(kMiB, target);
  });
  AwaitParked(point);
  auto close = std::async(std::launch::async, [&] { db.reset(); });
  EXPECT_TRUE(Waits(close));
  ReleaseParked(point);
  close.get();
  EXPECT_GT(eviction.get(), 0);
}

TEST_F(BufferPoolTest, EvictionSkipsBusyCachesAndRetriesThemIfNeeded) {
  auto first = Open("first");
  auto second = Open("second");
  EvictEverything();
  const duckdb::GlobalObjectCache::Handle busy{*first.instance};
  const duckdb::GlobalObjectCache::Handle other{*second.instance};
  auto& cache = duckdb::GlobalObjectCache::Get();
  cache.Put(busy, "busy", std::make_shared<CachedObject>(kMiB));
  cache.Put(busy, "read", std::make_shared<CachedObject>(kMiB));
  cache.Put(other, "other", std::make_shared<CachedObject>(kMiB));
  constexpr std::string_view point = "object_cache_hit";
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(point));
  auto hit = std::async(std::launch::async,
                        [&] { return cache.Get<CachedObject>(busy, "read"); });
  AwaitParked(point);
  auto skip = std::async(std::launch::async,
                         [&] { return cache.EvictToReduceMemory(kMiB, busy); });
  if (skip.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
    ReleaseParked(point);
    FAIL() << "Eviction waited on the first cache";
  }
  EXPECT_EQ(kMiB, skip.get());
  EXPECT_FALSE(cache.Get<CachedObject>(other, "other"));
  auto retry = std::async(
    std::launch::async, [&] { return cache.EvictToReduceMemory(kMiB, other); });
  EXPECT_TRUE(Waits(retry));
  ReleaseParked(point);
  EXPECT_TRUE(hit.get());
  EXPECT_EQ(kMiB, retry.get());
  EXPECT_FALSE(cache.Get<CachedObject>(busy, "busy"));
}

TEST_F(BufferPoolTest, AnAllocationWaitsForTheEvictionThatRuns) {
  auto db = Open("db");
  const MemoryLimit limit{6 * kMiB};
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  auto block = MakeBlock(db, 4 * kMiB, false);
  const auto allocate = [](uint64_t bytes) {
    return std::async(std::launch::async, [bytes] {
      return duckdb::BufferAllocator::Get().Allocate(bytes);
    });
  };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kBeforeWrite));
  auto evictor = allocate(3 * kMiB);
  AwaitParked();
  auto waiter = allocate(5 * kMiB / 2);
  EXPECT_TRUE(Waits(waiter));
  ReleaseParked();
  EXPECT_EQ(3 * kMiB, evictor.get().GetSize());
  EXPECT_EQ(5 * kMiB / 2, waiter.get().GetSize());
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, ASessionWaitsForAnEvictionOfItsBlocks) {
  auto db = Open("db");
  duckdb::Connection con{db};
  con.context->memory_limit.Set(6 * kMiB);
  auto& allocator = duckdb::BufferAllocator::Get(*con.context);
  auto& server = duckdb::BufferAllocator::Get();
  EvictEverything();
  for (auto* evicts : {&allocator, &server}) {
    SCOPED_TRACE(evicts == &server ? "server" : "session");
    absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
    const auto block = duckdb::BufferManager::GetBufferManager(*con.context)
                         .Allocate(MemoryTag::EXTENSION, 4 * kMiB, false)
                         .GetBlockHandle();
    if (evicts == &server) {
      auto& pool = BufferPool::Get();
      pool.SetLimit(pool.GetUsedMemory() + 2 * kMiB, "");
    }
    const auto allocate = [](duckdb::Allocator& from, uint64_t bytes) {
      return std::async(std::launch::async,
                        [&from, bytes] { return from.Allocate(bytes); });
    };
    ASSERT_TRUE(duckdb::FaultPoints::Arm(kBeforeWrite));
    auto evictor = allocate(*evicts, 3 * kMiB);
    AwaitParked();
    auto waiter = allocate(allocator, 5 * kMiB / 2);
    EXPECT_TRUE(Waits(waiter));
    ReleaseParked();
    EXPECT_EQ(3 * kMiB, evictor.get().GetSize());
    EXPECT_EQ(5 * kMiB / 2, waiter.get().GetSize());
    EXPECT_TRUE(block->GetMemory().IsUnloaded());
  }
}

TEST_F(BufferPoolTest, ARunningEvictionSparesCachedObjects) {
  auto db = Open("db");
  const MemoryLimit limit{6 * kMiB};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  cache.Put(target, "object", std::make_shared<CachedObject>(kMiB));
  auto block = MakeBlock(db, 4 * kMiB, false);
  const auto allocate = [](uint64_t bytes) {
    return std::async(std::launch::async, [bytes] {
      return duckdb::BufferAllocator::Get().Allocate(bytes);
    });
  };
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kBeforeWrite));
  auto evictor = allocate(3 * kMiB);
  AwaitParked();
  auto waiter = allocate(3 * kMiB / 2);
  EXPECT_TRUE(Waits(waiter));
  ReleaseParked();
  EXPECT_EQ(3 * kMiB, evictor.get().GetSize());
  EXPECT_EQ(3 * kMiB / 2, waiter.get().GetSize());
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_TRUE(cache.Get<CachedObject>(target, "object"));
}

TEST_F(BufferPoolTest, AnAllocationWaitsForACachedObjectThatGoes) {
  constexpr std::string_view kPoint = "object_cache_before_destroy";
  auto db = Open("db");
  const MemoryLimit limit{6 * kMiB};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  cache.Put(target, "object", std::make_shared<CachedObject>(4 * kMiB));
  const auto allocate = [](uint64_t bytes) {
    return std::async(std::launch::async, [bytes] {
      return duckdb::BufferAllocator::Get().Allocate(bytes);
    });
  };
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kPoint));
  auto evictor = allocate(3 * kMiB);
  AwaitParked(kPoint);
  auto waiter = allocate(5 * kMiB / 2);
  EXPECT_TRUE(Waits(waiter));
  ReleaseParked(kPoint);
  EXPECT_NO_THROW(EXPECT_EQ(3 * kMiB, evictor.get().GetSize()));
  EXPECT_NO_THROW(EXPECT_EQ(5 * kMiB / 2, waiter.get().GetSize()));
}

TEST_F(BufferPoolTest, AnAllocationWaitsForACachedObjectBeingDestroyed) {
  using Scope = duckdb::GlobalObjectCache::Scope;
  using Handle = duckdb::GlobalObjectCache::Handle;
  constexpr std::string_view kPoint = "test_object_destroy";
  const MemoryLimit limit{6 * kMiB};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto check = [&](std::string_view how, auto remove) {
    SCOPED_TRACE(how);
    auto scope = std::make_unique<Scope>();
    cache.Put(Handle{*scope}, "object",
              std::make_shared<CachedObject>(4 * kMiB));
    absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
    ASSERT_TRUE(duckdb::FaultPoints::Arm(kPoint));
    auto remover = std::async(std::launch::async, [&] { remove(scope); });
    AwaitParked(kPoint);
    auto waiter = std::async(std::launch::async, [] {
      return duckdb::BufferAllocator::Get().Allocate(3 * kMiB);
    });
    EXPECT_TRUE(Waits(waiter));
    ReleaseParked(kPoint);
    remover.get();
    EXPECT_NO_THROW(EXPECT_EQ(3 * kMiB, waiter.get().GetSize()));
  };
  check("close", [](std::unique_ptr<Scope>& scope) { scope.reset(); });
  check("delete", [&](std::unique_ptr<Scope>& scope) {
    cache.Delete<CachedObject>(Handle{*scope}, "object");
  });
  check("replace", [&](std::unique_ptr<Scope>& scope) {
    cache.Put(Handle{*scope}, "object", std::make_shared<CachedObject>(kKiB));
  });
}

TEST_F(BufferPoolTest, AnAllocationWaitsForAnObjectThatEntersTheCache) {
  constexpr std::string_view kPoint = "object_cache_before_insert";
  auto db = Open("db");
  const MemoryLimit limit{6 * kMiB};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*db.instance};
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kPoint));
  auto put = std::async(std::launch::async, [&] {
    cache.Put(target, "object", std::make_shared<CachedObject>(4 * kMiB));
  });
  AwaitParked(kPoint);
  auto waiter = std::async(std::launch::async, [] {
    return duckdb::BufferAllocator::Get().Allocate(3 * kMiB);
  });
  EXPECT_TRUE(Waits(waiter));
  ReleaseParked(kPoint);
  put.get();
  EXPECT_NO_THROW(EXPECT_EQ(3 * kMiB, waiter.get().GetSize()));
  EXPECT_FALSE(cache.Get<CachedObject>(target, "object"));
}

TEST_F(BufferPoolTest, AnAllocationTakesMemoryFreedBeforeItLooked) {
  constexpr std::string_view kPoint = "eviction_before_look";
  const MemoryLimit limit{6 * kMiB};
  auto held = duckdb::BufferAllocator::Get().Allocate(4 * kMiB);
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kPoint));
  auto allocated = std::async(std::launch::async, [] {
    return duckdb::BufferAllocator::Get().Allocate(3 * kMiB);
  });
  AwaitParked(kPoint);
  held.Reset();
  ReleaseParked(kPoint);
  EXPECT_NO_THROW(EXPECT_EQ(3 * kMiB, allocated.get().GetSize()));
}

TEST_F(BufferPoolTest, DatabaseCloseWaitsForItsSpillingResultBlock) {
  std::optional<duckdb::DuckDB> db = Open("db");
  const MemoryLimit limit{6 * kMiB};
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  duckdb::ColumnDataAllocator result{
    Buffers(*db),
    duckdb::ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES};
  std::weak_ptr<duckdb::BlockHandle> block;
  {
    duckdb::ChunkManagementState state;
    uint32_t id, offset;
    result.AllocateData(4 * kMiB, id, offset, &state);
    std::memset(result.GetDataPointer(state, id, offset), 0, 4 * kMiB);
    block = state.handles.at(id).GetBlockHandle();
  }
  ASSERT_FALSE(block.expired());
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kBeforeWrite));
  auto evictor = std::async(std::launch::async, [] {
    return duckdb::BufferAllocator::Get().Allocate(3 * kMiB);
  });
  AwaitParked();
  auto close = std::async(std::launch::async, [&] { db.reset(); });
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!block.expired() && std::chrono::steady_clock::now() < deadline) {
    if (close.wait_for(std::chrono::milliseconds(1)) ==
        std::future_status::ready) {
      break;
    }
  }
  EXPECT_TRUE(block.expired());
  EXPECT_TRUE(Waits(close));
  ReleaseParked();
  close.get();
  EXPECT_EQ(3 * kMiB, evictor.get().GetSize());
}
#endif

class ArenaAllocatorTest : public ::testing::Test {
 protected:
  SharedBudget _account;
  duckdb::Allocator _allocator{&_account};
};

TEST_F(ArenaAllocatorTest, ChargesOneAllocationPerChunk) {
  {
    duckdb::ArenaAllocator arena{_allocator};
    EXPECT_TRUE(arena.IsEmpty());
    EXPECT_EQ(0, arena.AllocationSize());
    EXPECT_EQ(0, _account.Used());
    auto* first = arena.Allocate(100);
    EXPECT_EQ(0, reinterpret_cast<uintptr_t>(first) % 16);
    EXPECT_EQ(4 * kKiB, arena.AllocationSize());
    EXPECT_EQ(arena.AllocationSize(), _account.Used());
    EXPECT_EQ(100, arena.SizeInBytes());
    arena.Allocate(64 * kKiB);
    EXPECT_EQ(4 * kKiB + 64 * kKiB + sizeof(duckdb::ArenaChunk),
              arena.AllocationSize());
    EXPECT_EQ(arena.AllocationSize(), _account.Used());
    EXPECT_EQ(100 + 64 * kKiB, arena.SizeInBytes());
  }
  EXPECT_EQ(0, _account.Used());
}

TEST_F(ArenaAllocatorTest, ResetKeepsAndCountsItsLastChunk) {
  duckdb::ArenaAllocator arena{_allocator};
  arena.Allocate(100);
  arena.Allocate(5000);
  const auto* last = arena.GetHead();
  arena.Reset();
  EXPECT_EQ(last, arena.GetHead());
  EXPECT_EQ(0, arena.SizeInBytes());
  EXPECT_EQ(8 * kKiB, arena.AllocationSize());
  EXPECT_EQ(8 * kKiB, _account.Used());
  auto* data = arena.Allocate(5000);
  std::memset(data, 1, 5000);
  EXPECT_EQ(last, arena.GetHead());
  arena.Destroy();
  EXPECT_TRUE(arena.IsEmpty());
  EXPECT_EQ(0, arena.AllocationSize());
  EXPECT_EQ(0, _account.Used());
  arena.Reset();
  EXPECT_EQ(0, arena.AllocationSize());
}

TEST_F(ArenaAllocatorTest, AlignsAndResizesItsNewestAllocationInPlace) {
  duckdb::ArenaAllocator arena{_allocator};
  arena.Allocate(3);
  auto* aligned = arena.AllocateAligned(10);
  EXPECT_EQ(0, reinterpret_cast<uintptr_t>(aligned) % 8);
  std::memcpy(aligned, "0123456789", 10);
  EXPECT_EQ(aligned, arena.ReallocateAligned(aligned, 16, 64));
  EXPECT_EQ(aligned, arena.Reallocate(aligned, 64, 16));
  auto* next = arena.Allocate(1);
  EXPECT_EQ(aligned + 16, next);
  auto* moved = arena.Reallocate(aligned, 16, 32);
  EXPECT_NE(aligned, moved);
  EXPECT_EQ(0, std::memcmp(moved, "0123456789", 10));
  const auto used = arena.SizeInBytes();
  arena.ShrinkHead(22);
  EXPECT_EQ(used - 22, arena.SizeInBytes());
  auto* far = arena.Reallocate(moved, 10, 100 * kKiB);
  EXPECT_EQ(0, std::memcmp(far, "0123456789", 10));
}

TEST_F(ArenaAllocatorTest, AnEmptyArenaServesEmptyAllocations) {
  duckdb::ArenaAllocator arena{_allocator};
  auto* empty = arena.Allocate(0);
  EXPECT_NE(nullptr, empty);
  EXPECT_NE(nullptr, arena.AllocateAligned(0));
  arena.ShrinkHead(0);
  EXPECT_TRUE(arena.IsEmpty());
  EXPECT_EQ(0, arena.SizeInBytes());
  EXPECT_EQ(0, _account.Used());
  auto* grown = arena.Reallocate(empty, 0, 24);
  std::memset(grown, 1, 24);
  EXPECT_NE(empty, grown);
  EXPECT_EQ(24, arena.SizeInBytes());
  auto* fresh = arena.Reallocate(nullptr, 0, 8);
  EXPECT_EQ(grown + 24, fresh);
  EXPECT_EQ(32, arena.SizeInBytes());
}

TEST_F(ArenaAllocatorTest, GrowthAndAlignmentCannotWrap) {
  duckdb::ArenaAllocator arena{_allocator, 0};
  auto* data = arena.Allocate(1);
  *data = 42;
  const auto size = arena.AllocationSize();
  constexpr auto huge = std::numeric_limits<uint64_t>::max();
  EXPECT_THROW(arena.Allocate(huge), duckdb::InternalException);
  EXPECT_THROW(arena.AllocateAligned(huge), duckdb::InternalException);
  EXPECT_THROW(arena.ReallocateAligned(data, 1, huge),
               duckdb::InternalException);
  EXPECT_EQ(size, _account.Used());
  EXPECT_EQ(1, arena.SizeInBytes());
  EXPECT_EQ(42, *data);
}

TEST_F(ArenaAllocatorTest, CountsWhatEachChunkHolds) {
  duckdb::ArenaAllocator arena{_allocator};
  size_t used = 0;
  for (int i = 0; i != 1000; ++i) {
    const size_t size = 1 + i * 37 % 300;
    auto* data = arena.Allocate(size);
    std::memset(data, i, size);
    arena.ShrinkHead(size / 2);
    used += size - size / 2;
  }
  EXPECT_NE(nullptr, arena.GetHead()->next);
  EXPECT_EQ(used, arena.SizeInBytes());
  EXPECT_EQ(arena.AllocationSize(), _account.Used());
  arena.Reset();
  EXPECT_EQ(nullptr, arena.GetHead()->next);
  EXPECT_EQ(0, arena.SizeInBytes());
  EXPECT_EQ(arena.AllocationSize(), _account.Used());
}

TEST_F(ArenaAllocatorTest, MoveHandsOverItsChunks) {
  duckdb::ArenaAllocator to{_allocator};
  std::string_view kept{"a string longer than what is inlined"};
  duckdb::string_t string;
  {
    duckdb::ArenaAllocator from{_allocator};
    from.Allocate(8 * kKiB);
    string = from.MakeString(kept);
    const auto size = from.AllocationSize();
    from.Move(to);
    EXPECT_TRUE(from.IsEmpty());
    EXPECT_EQ(0, from.AllocationSize());
    EXPECT_EQ(size, to.AllocationSize());
    EXPECT_EQ(size, _account.Used());
    from.Allocate(8);
    EXPECT_EQ(8, from.SizeInBytes());
  }
  EXPECT_EQ(kept, string.AsView());
  const auto used = to.SizeInBytes();
  to.Allocate(8);
  EXPECT_EQ(used + 8, to.SizeInBytes());
  to.Destroy();
  EXPECT_EQ(0, _account.Used());
}

}  // namespace
