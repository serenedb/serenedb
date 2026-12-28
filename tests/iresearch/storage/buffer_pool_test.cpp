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
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/buffer/buffer_pool_reservation.hpp>
#include <iresearch/storage/buffer/memory_budget.hpp>
#include <iresearch/storage/buffer/session_memory.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/standard_buffer_manager.hpp>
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
using duckdb::StandardBufferManager;
using tests::EvictEverything;
using tests::EvictFor;
using tests::MemoryLimit;

constexpr uint64_t kKiB = uint64_t{1} << 10;
constexpr uint64_t kMiB = uint64_t{1} << 20;

struct CachedObject final : duckdb::ObjectCacheEntry {
  explicit CachedObject(uint64_t bytes) : bytes{bytes} {}
  ~CachedObject() final { SDB_PARK_ONCE_ON_FAILURE("test_object_destroy"); }

  duckdb::idx_t GetEstimatedCacheMemory() const final { return bytes; }

  uint64_t bytes;
};

template<duckdb::CacheRank RANK>
class CachedData final : public duckdb::ObjectCacheEntry {
 public:
  explicit CachedData(uint64_t bytes) : _bytes{bytes} {}

  duckdb::idx_t GetEstimatedCacheMemory() const final { return _bytes; }

 private:
  duckdb::CacheRank Rank() const final { return RANK; }

  uint64_t _bytes;
};

class CachedBytes final : public duckdb::ObjectCacheEntry {
 public:
  explicit CachedBytes(uint64_t bytes) : _bytes(bytes) {}

  duckdb::idx_t GetEstimatedCacheMemory() const final { return _bytes.size(); }

 private:
  duckdb::CacheRank Rank() const final {
    return duckdb::CacheRank::DecodedData;
  }

  std::vector<uint8_t> _bytes;
};

using CachedExtra = CachedData<duckdb::CacheRank::DerivedData>;
using CachedDecoded = CachedData<duckdb::CacheRank::DecodedData>;

std::shared_ptr<duckdb::BlockHandle> MakeBlock(
  uint64_t bytes, bool can_destroy,
  duckdb::BufferManager& buffers = irs::Runtime::Get().Buffers()) {
  return buffers.Allocate(MemoryTag::EXTENSION, bytes, can_destroy)
    .GetBlockHandle();
}

class BufferPoolTest : public TestBase {};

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

TEST(SharedBudgetTest, LimitReductionReturnsTheShortfallAndStopsAtWhatIsUsed) {
  SharedBudget parent{2 * kMiB};
  SharedBudget child{parent, kMiB};
  ASSERT_FALSE(child.TryCharge(8 * kKiB, 0));
  ASSERT_FALSE(child.TryCharge(4 * kKiB, 1));
  EXPECT_EQ(0, child.Estimate());
  EXPECT_EQ(2 * kKiB, child.TrySetLimit(10 * kKiB));
  EXPECT_EQ(12 * kKiB, child.Limit());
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

TEST_F(BufferPoolTest, AnAllocationKeepsItsTag) {
  auto& pool = BufferPool::Get();
  auto& sorting = duckdb::BufferAllocator::Get(MemoryTag::ORDER_BY);
  const auto before = pool.GetTagMemory(MemoryTag::ORDER_BY);
  const auto others = pool.GetTagMemory(MemoryTag::ALLOCATOR);
  {
    auto data = sorting.Allocate(kMiB);
    EXPECT_EQ(kMiB, data.GetSize());
    EXPECT_EQ(MemoryTag::ORDER_BY, data.GetAllocator().Tag());
    data.Reallocate(3 * kMiB);
    duckdb::AllocatedData moved{std::move(data)};
    EXPECT_EQ(3 * kMiB, moved.GetSize());
    EXPECT_EQ(before + 3 * kMiB, pool.GetTagMemory(MemoryTag::ORDER_BY));
    data = duckdb::BufferAllocator::Get().Allocate(kMiB);
    std::swap(data, moved);
    EXPECT_EQ(MemoryTag::ALLOCATOR, moved.GetAllocator().Tag());
    EXPECT_EQ(others + kMiB, pool.GetTagMemory(MemoryTag::ALLOCATOR));
  }
  EXPECT_EQ(before, pool.GetTagMemory(MemoryTag::ORDER_BY));
  EXPECT_EQ(others, pool.GetTagMemory(MemoryTag::ALLOCATOR));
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

TEST_F(BufferPoolTest, BlocksAndCachedObjectsShareOneLimit) {
  const MemoryLimit limit{16 * kMiB};
  auto& pool = BufferPool::Get();
  auto& buffers = irs::Runtime::Get().Buffers();
  auto& allocator = pool.GetBufferAllocator();
  EXPECT_EQ(&allocator, &duckdb::BufferAllocator::Get());
  EXPECT_EQ(allocator.Budget(), buffers.GetBufferAllocator().Budget());
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  for (int i = 0; i != 8; ++i) {
    blocks.push_back(MakeBlock(kMiB, i % 2 == 0));
  }
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto& cached = irs::Runtime::Get().Objects();
  cache.Put(cached, "cached", std::make_shared<CachedObject>(4 * kMiB));
  const auto evicted = [&] {
    return absl::c_count_if(blocks, [](const auto& block) {
      return block->GetMemory().IsUnloaded();
    });
  };
  ASSERT_EQ(0, evicted());

  const auto pin = buffers.Allocate(MemoryTag::EXTENSION, 6 * kMiB);
  EXPECT_LT(0, evicted());
  EXPECT_LE(pool.GetUsedMemory(), pool.GetMaxMemory());
  EXPECT_NE(nullptr, cache.Get<CachedObject>(cached, "cached"));

  const auto data = duckdb::BufferAllocator::Get().Allocate(9 * kMiB);
  EXPECT_EQ(8, evicted());
  EXPECT_EQ(nullptr, cache.Get<CachedObject>(cached, "cached"));
  EXPECT_LE(pool.GetUsedMemory(), pool.GetMaxMemory());
}

TEST_F(BufferPoolTest, LoweringTheLimitReclaimsBeforeRetrying) {
  const MemoryLimit limit{8 * kMiB};
  auto& pool = BufferPool::Get();
  const auto pinned = pool.GetBufferAllocator().Allocate(2 * kMiB);
  const auto target = pool.GetUsedMemory();
  auto block = MakeBlock(kMiB, true);
  ASSERT_FALSE(block->GetMemory().IsUnloaded());
  pool.SetLimit(target, "");
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_EQ(target, pool.GetMaxMemory());
  EXPECT_THROW(pool.SetLimit(kMiB, ""), duckdb::OutOfMemoryException);
  EXPECT_EQ(target, pool.GetMaxMemory());
}

TEST_F(BufferPoolTest, AnAutomaticCacheSizeFollowsTheMemoryLimit) {
  auto& pool = BufferPool::Get();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetAutomaticMaxMemory(pool.GetMaxMemory());
  const auto limit = pool.GetUsedMemory() + 4096 * kMiB;
  pool.SetLimit(limit, "");
  EXPECT_EQ(limit, pool.GetMaxMemory());
  EXPECT_EQ(duckdb::GlobalObjectCache::DefaultMaxMemory(limit),
            cache.GetMaxMemory());
}

TEST_F(BufferPoolTest, AllocatorSettingsChangeThePool) {
  auto& pool = BufferPool::Get();
  const auto threshold = pool.GetAllocatorBulkDeallocationFlushThreshold();
  const auto cache_min = pool.GetExternalFileCacheMinMemory();
  duckdb::Connection live;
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

TEST_F(BufferPoolTest, AClosedScopeLeavesNothingInTheObjectCache) {
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto used = BufferPool::Get().GetUsedMemory();
  const auto cached = cache.GetCurrentMemory();
  const duckdb::GlobalObjectCache::Scope kept;
  const duckdb::GlobalObjectCache::Handle first{kept};
  cache.Put(first, "same", std::make_shared<CachedObject>(kMiB));
  std::weak_ptr<CachedObject> dropped;
  {
    const duckdb::GlobalObjectCache::Scope closed;
    const duckdb::GlobalObjectCache::Handle second{closed};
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

  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto bytes = cache.GetCurrentMemory();
  const auto other = std::make_shared<Other>();
  cache.Put(target, "same", other);
  EXPECT_FALSE(cache.Get<CachedObject>(target, "same"));
  cache.Put(target, "same", std::make_shared<CachedObject>(kKiB));
  const auto replacement = std::make_shared<CachedObject>(2 * kKiB);
  cache.Put(target, "same", replacement);
  EXPECT_EQ(replacement, cache.Get<CachedObject>(target, "same"));
  EXPECT_EQ(other, cache.Get<Other>(target, "same"));
  EXPECT_EQ(2, cache.GetEntryCount(target));
  EXPECT_EQ(bytes + 3 * kKiB, cache.GetCurrentMemory());

  cache.Delete<CachedObject>(target, "same");
  EXPECT_FALSE(cache.Get<CachedObject>(target, "same"));
  EXPECT_EQ(other, cache.Get<Other>(target, "same"));
  EXPECT_EQ(1, cache.GetEntryCount(target));
  EXPECT_EQ(bytes + kKiB, cache.GetCurrentMemory());
}

TEST_F(BufferPoolTest, CacheAdmissionUsesTheRoomLeftInTheTargetCache) {
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Scope other;
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(4 * kKiB);
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "cached", std::make_shared<CachedObject>(kKiB));
  cache.Put(duckdb::GlobalObjectCache::Handle{other}, "other",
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

TEST_F(BufferPoolTest, EntriesThatGoFirstTakeNoRoomFromOthers) {
  const duckdb::GlobalObjectCache::Scope first;
  const duckdb::GlobalObjectCache::Scope second;
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(4 * kMiB);
  auto& pool = BufferPool::Get();
  const auto before = pool.GetTagMemory(MemoryTag::OBJECT_CACHE);
  const duckdb::GlobalObjectCache::Handle local{first};
  const duckdb::GlobalObjectCache::Handle other{second};
  cache.Put(local, "a", std::make_shared<CachedObject>(kMiB));
  cache.Put(local, "a", std::make_shared<CachedExtra>(kMiB));
  cache.Put(local, "b", std::make_shared<CachedExtra>(2 * kMiB));
  EXPECT_EQ(4 * kMiB, cache.GetCurrentMemory());
  EXPECT_TRUE(cache.CanAdmit(local, 3 * kMiB));
  EXPECT_FALSE(cache.CanAdmit(local, 3 * kMiB + 1));
  EXPECT_TRUE(cache.CanAdmit(local, kMiB, true));
  EXPECT_FALSE(cache.CanAdmit(local, kMiB + 1, true));

  auto held = cache.Get<CachedExtra>(local, "a");
  cache.Put(other, "c", std::make_shared<CachedObject>(kMiB));
  EXPECT_FALSE(cache.Get<CachedExtra>(local, "b"));
  EXPECT_EQ(held, cache.Get<CachedExtra>(local, "a"));
  EXPECT_EQ(3 * kMiB, cache.GetCurrentMemory());

  cache.Put(local, "d", std::make_shared<CachedObject>(2 * kMiB));
  EXPECT_FALSE(cache.Get<CachedExtra>(local, "a"));
  EXPECT_TRUE(cache.Get<CachedObject>(local, "a"));
  EXPECT_TRUE(cache.Get<CachedObject>(other, "c"));
  EXPECT_TRUE(cache.Get<CachedObject>(local, "d"));
  EXPECT_EQ(4 * kMiB, cache.GetCurrentMemory());
  EXPECT_EQ(before + 5 * kMiB, pool.GetTagMemory(MemoryTag::OBJECT_CACHE));
  EXPECT_TRUE(cache.CanAdmit(local, kMiB));
  EXPECT_FALSE(cache.CanAdmit(local, kMiB + 1));
  held.reset();
  EXPECT_EQ(before + 4 * kMiB, pool.GetTagMemory(MemoryTag::OBJECT_CACHE));
}

TEST_F(BufferPoolTest, EntriesThatGoFirstAreCountedByKey) {
  const duckdb::GlobalObjectCache::Scope scope;
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(4 * kMiB);
  const duckdb::GlobalObjectCache::Handle target{scope};
  const auto check = [&](uint64_t bytes) {
    EXPECT_EQ(bytes, cache.GetCurrentMemory());
    EXPECT_TRUE(cache.CanAdmit(target, 3 * kMiB));
    EXPECT_FALSE(cache.CanAdmit(target, 3 * kMiB + 1));
    EXPECT_TRUE(cache.HasRoom(4 * kMiB - bytes));
    EXPECT_FALSE(cache.HasRoom(4 * kMiB - bytes + 1));
  };
  cache.Put(target, "key", std::make_shared<CachedObject>(kMiB));
  check(kMiB);
  cache.Put(target, "key", std::make_shared<CachedExtra>(kMiB));
  check(2 * kMiB);
  cache.Put(target, "key", std::make_shared<CachedExtra>(2 * kMiB));
  check(3 * kMiB);
  const auto held = cache.Get<CachedExtra>(target, "key");
  cache.Put(target, "key", std::make_shared<CachedExtra>(kMiB));
  check(2 * kMiB);
  cache.Delete<CachedExtra>(target, "key");
  check(kMiB);
  cache.Put(target, "key", held);
  check(3 * kMiB);
  cache.Put(target, "key", std::make_shared<CachedExtra>(5 * kMiB));
  check(kMiB);
}

TEST_F(BufferPoolTest, MemoryPressureTakesIdleEntriesThatGoFirst) {
  const duckdb::GlobalObjectCache::Scope first;
  const duckdb::GlobalObjectCache::Scope second;
  auto& cache = duckdb::GlobalObjectCache::Get();
  auto& pool = BufferPool::Get();
  const MemoryLimit limit{5 * kMiB};
  const duckdb::GlobalObjectCache::Handle local{first};
  const duckdb::GlobalObjectCache::Handle other{second};
  cache.Put(other, "old", std::make_shared<CachedObject>(kMiB));
  cache.Put(local, "held", std::make_shared<CachedExtra>(kMiB));
  cache.Put(local, "idle", std::make_shared<CachedExtra>(kMiB));
  const auto held = cache.Get<CachedExtra>(local, "held");
  cache.Put(other, "new", std::make_shared<CachedObject>(kMiB));
  const auto block = MakeBlock(kMiB, true);
  const auto data = pool.GetBufferAllocator().Allocate(2 * kMiB);
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_FALSE(cache.Get<CachedExtra>(local, "idle"));
  EXPECT_EQ(held, cache.Get<CachedExtra>(local, "held"));
  EXPECT_TRUE(cache.Get<CachedObject>(other, "old"));
  EXPECT_TRUE(cache.Get<CachedObject>(other, "new"));
  EXPECT_LE(pool.GetUsedMemory(), pool.GetMaxMemory());

  EXPECT_THROW(pool.GetBufferAllocator().Allocate(3 * kMiB),
               duckdb::OutOfMemoryException);
  EXPECT_EQ(held, cache.Get<CachedExtra>(local, "held"));
  EXPECT_EQ(kMiB, cache.GetCurrentMemory());
}

TEST_F(BufferPoolTest, EntriesThatGoFirstPushNothingOut) {
  const duckdb::GlobalObjectCache::Scope scope;
  auto& cache = duckdb::GlobalObjectCache::Get();
  const MemoryLimit limit{4 * kMiB};
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "cached", std::make_shared<CachedObject>(kMiB));
  const auto block = MakeBlock(5 * kMiB / 2, true);
  cache.Put(target, "refused", std::make_shared<CachedExtra>(kMiB));
  EXPECT_FALSE(cache.Get<CachedExtra>(target, "refused"));
  EXPECT_TRUE(cache.Get<CachedObject>(target, "cached"));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
  cache.Put(target, "fits", std::make_shared<CachedExtra>(kMiB / 4));
  EXPECT_TRUE(cache.Get<CachedExtra>(target, "fits"));
}

TEST_F(BufferPoolTest, EvictionReleasesOnlyTheCachesOwnership) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  const MemoryLimit limit{kMiB};
  auto& root = BufferPool::Get().Root();
  const auto before = root.Used();
  auto held = std::make_shared<CachedObject>(kMiB);
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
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
  const duckdb::GlobalObjectCache::Scope first;
  const duckdb::GlobalObjectCache::Scope second;
  const duckdb::GlobalObjectCache::Scope third;
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(3 * kMiB);
  const duckdb::GlobalObjectCache::Handle other{first};
  const duckdb::GlobalObjectCache::Handle local{second};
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

  const duckdb::GlobalObjectCache::Handle empty{third};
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
  const duckdb::GlobalObjectCache::Scope first;
  const duckdb::GlobalObjectCache::Scope second;
  const duckdb::GlobalObjectCache::Scope third;
  EvictEverything();
  auto& cache = duckdb::GlobalObjectCache::Get();
  const absl::Cleanup restore = [&cache, old = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(old);
  };
  cache.SetMaxMemory(7 * kMiB);
  const duckdb::GlobalObjectCache::Handle small{first};
  const duckdb::GlobalObjectCache::Handle full{second};
  const duckdb::GlobalObjectCache::Handle growing{third};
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
  const MemoryLimit limit{4 * kMiB};
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  for (int i = 0; i != 3; ++i) {
    blocks.push_back(MakeBlock(kMiB, true));
  }
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "cached", std::make_shared<CachedObject>(2 * kMiB));
  EXPECT_TRUE(cache.Get<CachedObject>(target, "cached"));
  EXPECT_TRUE(absl::c_any_of(
    blocks, [](const auto& block) { return block->GetMemory().IsUnloaded(); }));
}

TEST_F(BufferPoolTest, DecodedDataGoesBeforeABlockIsWritten) {
  const MemoryLimit limit{40 * kMiB};
  const auto block = MakeBlock(10 * kMiB, false);
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "object", std::make_shared<CachedObject>(4 * kMiB));
  cache.Put(target, "old", std::make_shared<CachedDecoded>(8 * kMiB));
  cache.Put(target, "new", std::make_shared<CachedDecoded>(2 * kMiB));
  auto& buffers = irs::Runtime::Get().Buffers();
  const auto first = buffers.Allocate(MemoryTag::EXTENSION, 20 * kMiB);
  EXPECT_FALSE(cache.Get<CachedDecoded>(target, "old"));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
  const auto second = buffers.Allocate(MemoryTag::EXTENSION, 8 * kMiB);
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_TRUE(cache.Get<CachedDecoded>(target, "new"));
  EXPECT_TRUE(cache.Get<CachedObject>(target, "object"));
}

#ifdef SERENEDB_HAVE_JEMALLOC
TEST_F(BufferPoolTest, MemoryOfDataThatMakesRoomGoesBackToTheSystem) {
  const MemoryLimit limit{64 * kMiB};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  for (const auto* key : {"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}) {
    cache.Put(target, key, std::make_shared<CachedBytes>(5 * kMiB));
  }
  auto& buffers = irs::Runtime::Get().Buffers();
  const auto large = buffers.Allocate(MemoryTag::EXTENSION, 56 * kMiB);
  EXPECT_FALSE(cache.Get<CachedBytes>(target, "a"));
  const auto next = buffers.Allocate(MemoryTag::EXTENSION, kMiB);
  EXPECT_LT(duckdb::Heap::UnpurgedBytes().GetIndex(), 64 * kMiB / 16);
}
#endif

TEST_F(BufferPoolTest, NoBlockIsWrittenToKeepDecodedData) {
  const MemoryLimit limit{16 * kMiB};
  const auto block = MakeBlock(10 * kMiB, false);
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "old", std::make_shared<CachedDecoded>(4 * kMiB));
  cache.Put(target, "new", std::make_shared<CachedDecoded>(4 * kMiB));
  EXPECT_FALSE(cache.Get<CachedDecoded>(target, "old"));
  EXPECT_TRUE(cache.Get<CachedDecoded>(target, "new"));
  cache.Put(target, "large", std::make_shared<CachedDecoded>(8 * kMiB));
  EXPECT_FALSE(cache.Get<CachedDecoded>(target, "large"));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
  cache.Put(target, "object", std::make_shared<CachedObject>(8 * kMiB));
  EXPECT_TRUE(cache.Get<CachedObject>(target, "object"));
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, MissingMemoryIsWhatEvictionCannotFree) {
  auto& pool = BufferPool::Get();
  const MemoryLimit limit{8 * kMiB};
  const auto pinned = irs::Runtime::Get().Buffers().Allocate(
    MemoryTag::EXTENSION, 5 * kMiB, true);
  const auto block = MakeBlock(2 * kMiB, true);
  EXPECT_EQ(0, pool.MissingFor({}, kMiB / 2));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
  EXPECT_EQ(0, pool.MissingFor({}, 2 * kMiB));
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  const auto room = pool.GetMaxMemory() - pool.GetUsedMemory();
  EXPECT_EQ(kMiB, pool.MissingFor({}, room + kMiB));
}

TEST_F(BufferPoolTest, ThreadsThatMissTheSameMemoryEvictItOnce) {
  constexpr size_t kThreads = 8;
  constexpr size_t kBlocks = 96;
  constexpr size_t kMissing = 16;
  auto& pool = BufferPool::Get();
  const MemoryLimit limit{kBlocks * kMiB};
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  while (blocks.size() != kBlocks - 1) {
    blocks.push_back(MakeBlock(kMiB, true));
  }
  {
    std::barrier<> ready{kThreads};
    std::vector<std::jthread> threads;
    while (threads.size() != kThreads) {
      threads.emplace_back([&] {
        ready.arrive_and_wait();
        EXPECT_EQ(0, pool.MissingFor({}, kMissing * kMiB));
      });
    }
  }
  const auto evicted = absl::c_count_if(
    blocks, [](const auto& block) { return block->GetMemory().IsUnloaded(); });
  EXPECT_GE(evicted, kMissing - 1);
  EXPECT_LE(evicted, kMissing + 4 * kThreads);
}

TEST_F(BufferPoolTest, MemoryPressureKeepsCachedObjectsInUse) {
  const duckdb::GlobalObjectCache::Scope first;
  const duckdb::GlobalObjectCache::Scope second;
  auto& cache = duckdb::GlobalObjectCache::Get();
  const MemoryLimit limit{4 * kMiB};
  const duckdb::GlobalObjectCache::Handle local{first};
  const duckdb::GlobalObjectCache::Handle other{second};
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

  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  EXPECT_FALSE(cache.CanAdmit(target, 0));
  cache.Put(target, "null", std::shared_ptr<CachedObject>{});
  cache.Put(target, "empty", std::make_shared<CachedObject>(0));
  cache.Put(
    target, "huge",
    std::make_shared<Unaccounted>(BufferPool::Get().GetMaxMemory() + 1));
  EXPECT_EQ(0, cache.GetEntryCount(target));
}

TEST_F(BufferPoolTest, AnObjectCachedUnderTwoKeysIsChargedOnce) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  auto& pool = BufferPool::Get();
  const auto before = pool.GetTagMemory(MemoryTag::OBJECT_CACHE);
  const auto object = std::make_shared<CachedObject>(kMiB);
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "first", object);
  cache.Put(target, "second", object);
  EXPECT_EQ(object, cache.Get<CachedObject>(target, "first"));
  EXPECT_EQ(object, cache.Get<CachedObject>(target, "second"));
  EXPECT_EQ(before + kMiB, pool.GetTagMemory(MemoryTag::OBJECT_CACHE));
}

TEST_F(BufferPoolTest, AHandleOutlivingItsScopeFindsAndKeepsNothing) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  duckdb::GlobalObjectCache::Handle handle;
  {
    const duckdb::GlobalObjectCache::Scope scope;
    handle = duckdb::GlobalObjectCache::Handle{scope};
  }
  EXPECT_FALSE(cache.Get<std::string>(handle));
  EXPECT_THROW(cache.GetOrCreate<std::string>(handle),
               duckdb::ConnectionException);
  cache.Put(handle, "late", std::make_shared<CachedObject>(kKiB));
  EXPECT_EQ(0, cache.GetEntryCount(handle));
}

TEST_F(BufferPoolTest, AnExplicitCacheSizeOutlastsMemoryLimitChanges) {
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
  StandardBufferManager buffers{(test_dir() / "full").string()};
  buffers.SetSwapLimit(0);
  const MemoryLimit limit{2 * kMiB};
  auto block = MakeBlock(3 * kMiB / 2, false, buffers);
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "dropped", std::make_shared<CachedObject>(kMiB));
  EXPECT_FALSE(cache.Get<CachedObject>(target, "dropped"));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, ATemporaryFileErrorFailsTheReclaim) {
  const auto file = test_dir() / "file";
  std::ofstream{file} << "not a directory";
  StandardBufferManager buffers{(file / "tmp").string()};
  EvictEverything();
  auto block = MakeBlock(kMiB, false, buffers);
  try {
    EvictFor(kMiB);
    ADD_FAILURE() << "the reclaim succeeded";
  } catch (const duckdb::OutOfMemoryException& e) {
    EXPECT_TRUE(absl::StrContains(e.what(), "failed to free")) << e.what();
  }
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, ABufferLargerThanTheLimitIsRefusedAndASmallOneEvicts) {
  auto& pool = BufferPool::Get();
  EXPECT_THROW(MakeBlock(pool.GetMaxMemory() + 1, true),
               duckdb::OutOfMemoryException);
  const MemoryLimit limit{2 * kMiB};
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  while (pool.GetMaxMemory() - pool.GetUsedMemory() > 128 * kKiB) {
    blocks.push_back(MakeBlock(64 * kKiB, true));
  }
  const auto room = pool.GetMaxMemory() - pool.GetUsedMemory();
  const auto small = irs::Runtime::Get().Buffers().RegisterSmallMemory(
    duckdb::QueryContext(), MemoryTag::EXTENSION, room + 64 * kKiB);
  EXPECT_TRUE(absl::c_any_of(
    blocks, [](const auto& block) { return block->GetMemory().IsUnloaded(); }));
}

TEST_F(BufferPoolTest, ASessionAllocationEvictsTheRuntimesCacheFirst) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  duckdb::Connection con;
  auto& session = duckdb::BufferManager::GetBufferManager(*con.context);
  auto& blocks = irs::Runtime::Get().Buffers().GetTemporaryBlockManager();
  const MemoryLimit limit{4 * kMiB};
  const duckdb::GlobalObjectCache::Handle other{scope};
  const auto& local = irs::Runtime::Get().Objects();
  cache.Put(other, "other", std::make_shared<CachedObject>(2 * kMiB));
  cache.Put(local, "local", std::make_shared<CachedObject>(2 * kMiB));
  const auto pin = session.Allocate(MemoryTag::EXTENSION, &blocks);
  EXPECT_FALSE(cache.Get<CachedObject>(local, "local"));
  EXPECT_TRUE(cache.Get<CachedObject>(other, "other"));
}

TEST_F(BufferPoolTest, ASessionLimitCapsOnlyItsSession) {
  duckdb::Connection limited;
  duckdb::Connection other;
  auto& context = *limited.context;
  auto& pool = BufferPool::Get();
  const auto before = pool.GetUsedMemory();
  auto& budget = context.memory->budget;
  auto& buffers = duckdb::BufferManager::GetBufferManager(context);
  EXPECT_EQ(pool.GetMaxMemory(), buffers.GetMaxMemory());
  auto data = duckdb::Allocator::Get(context).Allocate(kMiB);
  EXPECT_EQ(kMiB, budget.Used());
  EXPECT_EQ(before + kMiB, buffers.GetUsedMemory());
  data.Reset();
  budget.SetLimit(3 * kMiB);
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

  budget.SetLimit(SharedBudget::kUnlimited);
  EXPECT_EQ(pool.GetMaxMemory(), buffers.GetMaxMemory());
  EXPECT_EQ(8 * kMiB,
            duckdb::BufferAllocator::Get(context).Allocate(8 * kMiB).GetSize());
  plain.Reset();
  pooled.Reset();
  EXPECT_EQ(64 * kKiB, budget.Used());
}

TEST_F(BufferPoolTest, ALimitAboveTheServersLeavesTheServerLimit) {
  duckdb::Connection con;
  const MemoryLimit limit{4 * kMiB};
  auto& pool = BufferPool::Get();
  auto& budget = con.context->memory->budget;
  budget.SetLimit(2 * pool.GetMaxMemory());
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
  EXPECT_EQ(0, budget.Used());
}

TEST_F(BufferPoolTest, AFullSessionEvictsOnlyItsOwnBlocks) {
  duckdb::Connection con;
  duckdb::Connection other;
  auto& budget = con.context->memory->budget;
  const auto allocate = [](duckdb::Connection& target, uint64_t bytes) {
    return duckdb::BufferManager::GetBufferManager(*target.context)
      .Allocate(MemoryTag::EXTENSION, bytes, false);
  };
  const auto shared = MakeBlock(kMiB, false);
  const auto foreign = allocate(other, kMiB).GetBlockHandle();
  auto first = allocate(con, 2 * kMiB).GetBlockHandle();
  budget.SetLimit(4 * kMiB);
  const auto pinned = allocate(con, kMiB);
  const auto second = allocate(con, 2 * kMiB).GetBlockHandle();
  EXPECT_TRUE(first->GetMemory().IsUnloaded());
  EXPECT_TRUE(first->GetMemory().HasTemporaryFile());
  EXPECT_FALSE(second->GetMemory().IsUnloaded());
  EXPECT_FALSE(pinned.GetBlockHandle()->GetMemory().IsUnloaded());
  EXPECT_FALSE(shared->GetMemory().IsUnloaded());
  EXPECT_FALSE(foreign->GetMemory().IsUnloaded());
  EXPECT_GE(4 * kMiB, budget.Used());

  const auto reloaded = irs::Runtime::Get().Buffers().Pin(first);
  EXPECT_TRUE(second->GetMemory().IsUnloaded());
  EXPECT_FALSE(foreign->GetMemory().IsUnloaded());
  EXPECT_LE(3 * kMiB, budget.Used());
  EXPECT_GE(4 * kMiB, budget.Used());
  EXPECT_THROW(allocate(con, 2 * kMiB), duckdb::OutOfMemoryException);
  EXPECT_THROW(allocate(con, 5 * kMiB), duckdb::OutOfMemoryException);
}

TEST_F(BufferPoolTest, MissingMemoryCountsTheLimitOfTheSession) {
  duckdb::Connection con;
  duckdb::Connection other;
  auto& context = *con.context;
  auto& pool = BufferPool::Get();
  auto& budget = context.memory->budget;
  const auto allocate = [](duckdb::Connection& target, uint64_t bytes) {
    return duckdb::BufferManager::GetBufferManager(*target.context)
      .Allocate(MemoryTag::EXTENSION, bytes, false)
      .GetBlockHandle();
  };
  const auto foreign = allocate(other, kMiB);
  const auto block = allocate(con, 2 * kMiB);
  const auto sorted = context.memory->sort_allocator.Allocate(2 * kMiB);
  EXPECT_LE(4 * kMiB, budget.Used());
  EXPECT_EQ(0, pool.MissingFor(context, 8 * kMiB));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
  budget.SetLimit(8 * kMiB);
  EXPECT_EQ(0, pool.MissingFor(context, 6 * kMiB));
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_FALSE(foreign->GetMemory().IsUnloaded());
  EXPECT_EQ(kMiB, pool.MissingFor(context, 7 * kMiB));
  EXPECT_EQ(0, pool.MissingFor(*other.context, 7 * kMiB));
  auto& memory = duckdb::TemporaryMemoryManager::Get(context);
  EXPECT_GE(8 * kMiB, memory.GetMemoryLimit(context));
  EXPECT_LT(8 * kMiB, memory.GetMemoryLimit(*other.context));
}

TEST_F(BufferPoolTest, AFullServerEvictsTheBlocksOfASession) {
  duckdb::Connection con;
  const auto block = duckdb::BufferManager::GetBufferManager(*con.context)
                       .Allocate(MemoryTag::EXTENSION, kMiB, false)
                       .GetBlockHandle();
  EvictFor(kMiB);
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
  EXPECT_EQ(0, con.context->memory->budget.Used());
}

TEST_F(BufferPoolTest, ALowerSessionLimitAppliesToTheNextAllocation) {
  duckdb::Connection con;
  auto& context = *con.context;
  auto held = duckdb::BufferAllocator::Get(context).Allocate(4 * kMiB);
  context.memory->budget.SetLimit(2 * kMiB);
  EXPECT_THROW(duckdb::BufferAllocator::Get(context).Allocate(kMiB),
               duckdb::OutOfMemoryException);
  held.Reset();
  EXPECT_EQ(kMiB,
            duckdb::BufferAllocator::Get(context).Allocate(kMiB).GetSize());
}

TEST_F(BufferPoolTest, ASessionPaysForItsBlocksWithoutAQueryContext) {
  duckdb::Connection con;
  const auto& budget = con.context->memory->budget;
  auto& buffers = duckdb::BufferManager::GetBufferManager(*con.context);
  {
    const auto block = buffers.Allocate(duckdb::QueryContext{},
                                        MemoryTag::EXTENSION, kMiB, false);
    EXPECT_LE(kMiB, budget.Used());
  }
  EXPECT_EQ(0, budget.Used());
  {
    const auto block = buffers.Allocate(
      duckdb::QueryContext{}, MemoryTag::EXTENSION,
      &irs::Runtime::Get().Buffers().GetTemporaryBlockManager(), false);
    EXPECT_LE(buffers.GetBlockSize(), budget.Used());
  }
  EXPECT_EQ(0, budget.Used());
  const auto small = buffers.RegisterSmallMemory(
    duckdb::QueryContext{}, MemoryTag::EXTENSION, 64 * kKiB);
  EXPECT_EQ(64 * kKiB, budget.Used());
}

TEST_F(BufferPoolTest, APreparedStatementCanOutliveItsConnection) {
  std::optional<duckdb::Connection> con{std::in_place};
  auto statement =
    con->Prepare("SELECT a, a || 'x' AS b FROM (VALUES (1), (2)) t(a)");
  ASSERT_FALSE(statement->HasError()) << statement->GetError();
  con.reset();
  EXPECT_TRUE(statement->Execute({})->HasError());
  statement.reset();
}

TEST_F(BufferPoolTest, ABufferManagerWithoutTemporaryDirectoryListsNoFiles) {
  EXPECT_TRUE(StandardBufferManager{""}.GetTemporaryFiles().empty());
}

TEST_F(BufferPoolTest, RemovedObjectsCanAccessTheCacheDuringDestruction) {
  struct Observed final : duckdb::ObjectCacheEntry {
    Observed(const duckdb::GlobalObjectCache::Scope& scope,
             std::vector<size_t>& counts)
      : scope{scope}, counts{counts} {}

    ~Observed() final {
      counts.push_back(duckdb::GlobalObjectCache::Get().GetEntryCount(
        duckdb::GlobalObjectCache::Handle{scope}));
    }

    duckdb::idx_t GetEstimatedCacheMemory() const final { return kKiB; }

    const duckdb::GlobalObjectCache::Scope& scope;
    std::vector<size_t>& counts;
  };

  std::vector<size_t> counts;
  {
    const duckdb::GlobalObjectCache::Scope scope;
    EvictEverything();
    auto& cache = duckdb::GlobalObjectCache::Get();
    const duckdb::GlobalObjectCache::Handle target{scope};
    const auto put = [&] {
      cache.Put(target, "key", std::make_shared<Observed>(scope, counts));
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

TEST_F(BufferPoolTest, MemoryPressureStartsWithTheRuntimesCache) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle other{scope};
  const auto& local = irs::Runtime::Get().Objects();
  const MemoryLimit limit{5 * kMiB};
  cache.Put(other, "other", std::make_shared<CachedObject>(2 * kMiB));
  cache.Put(local, "local", std::make_shared<CachedObject>(2 * kMiB));
  {
    const auto pin =
      irs::Runtime::Get().Buffers().Allocate(MemoryTag::EXTENSION, 2 * kMiB);
    EXPECT_FALSE(cache.Get<CachedObject>(local, "local"));
    EXPECT_TRUE(cache.Get<CachedObject>(other, "other"));
  }
  cache.Put(local, "local", std::make_shared<CachedObject>(2 * kMiB));
  auto data = duckdb::BufferAllocator::Get().Allocate(2 * kMiB);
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

TEST_F(BufferPoolTest, ConcurrentCreatorsReturnTheSamePersistentObject) {
  struct Entry {
    Entry() = default;
    explicit Entry(std::atomic<int>& built) { ++built; }
  };

  auto& cache = duckdb::GlobalObjectCache::Get();
  std::barrier<> ready{2};
  std::atomic<int> built{0};
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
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

TEST_F(BufferPoolTest, PersistentObjectsSurviveEvictionUntilTheirScopeCloses) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope other;
  std::weak_ptr<std::string> object;
  {
    const duckdb::GlobalObjectCache::Scope scope;
    const duckdb::GlobalObjectCache::Handle target{scope};
    EvictEverything();
    const auto bytes = cache.GetCurrentMemory();
    object = cache.GetOrCreate<std::string>(target, "same", "value");
    EXPECT_FALSE(
      cache.Get<std::string>(duckdb::GlobalObjectCache::Handle{other}, "same"));
    EXPECT_FALSE(cache.Get<std::string>(target, "different"));
    EXPECT_FALSE(cache.Get<int>(target, "same"));
    const auto number = cache.GetOrCreate<int>(target, "same", 42);
    ASSERT_NE(nullptr, number);
    EXPECT_EQ(42, *number);
    EXPECT_EQ(bytes, cache.GetCurrentMemory());
    EXPECT_EQ(0, cache.GetEntryCount(target));

    cache.Put(target, "same", std::make_shared<CachedObject>(kKiB));
    EXPECT_EQ(kKiB, cache.EvictToReduceMemory(kKiB, target));
    EXPECT_FALSE(cache.Get<CachedObject>(target, "same"));
    ASSERT_FALSE(object.expired());
    EXPECT_EQ(object.lock(), cache.Get<std::string>(target, "same"));
    EXPECT_EQ("value", *cache.GetOrCreate<std::string>(target, "same", "new"));
    EXPECT_EQ(number, cache.Get<int>(target, "same"));
  }
  EXPECT_TRUE(object.expired());
}

TEST_F(BufferPoolTest, SessionsShareTheParquetMetadataOfAFile) {
  duckdb::Connection one;
  duckdb::Connection two;
  const auto run = [](duckdb::Connection& connection, const std::string& sql) {
    auto result = connection.Query(sql);
    return result->HasError() ? result->GetError()
                              : result->Collection().GetValue(0, 0).ToString();
  };
  for (auto* connection : {&one, &two}) {
    ASSERT_FALSE(
      connection->Query("SET parquet_metadata_cache = true")->HasError());
  }
  const auto path = (test_dir() / "shared.parquet").string();
  const auto count =
    absl::StrCat("SELECT count(*) FROM read_parquet('", path, "')");
  ASSERT_EQ("3",
            run(one, absl::StrCat("COPY (FROM range(3)) TO '", path, "'")));
  const auto& cache = duckdb::GlobalObjectCache::Get();
  const auto& objects = irs::Runtime::Get().Objects();
  const auto entries = cache.GetEntryCount(objects);
  EXPECT_EQ("3", run(one, count));
  EXPECT_EQ(entries + 1, cache.GetEntryCount(objects));
  EXPECT_EQ("3", run(two, count));
  EXPECT_EQ(entries + 1, cache.GetEntryCount(objects));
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
  auto& buffers = irs::Runtime::Get().Buffers();
  auto handle =
    buffers.RegisterUnloadedMemory(duckdb::MemoryTag::EXTERNAL_FILE_CACHE, kMiB,
                                   duckdb::DestroyBufferUpon::EVICTION);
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
    StandardBufferManager buffers{(test_dir() / "spilled").string()};
    auto block = MakeBlock(kMiB, true, buffers);
    loaded = block->GetMemory().shared_from_this();
    EXPECT_LT(used, pool.GetUsedMemory());
    block.reset();
    EXPECT_TRUE(loaded->IsUnloaded());
    EXPECT_EQ(nullptr, loaded->GetBuffer());
    EXPECT_EQ(used, pool.GetUsedMemory());

    block = MakeBlock(kMiB, false, buffers);
    spilled = block->GetMemory().shared_from_this();
    {
      auto lock = spilled->GetLock();
      spilled->Unload(lock);
    }
    EXPECT_TRUE(spilled->HasTemporaryFile());
    EXPECT_EQ(1, buffers.GetTemporaryFiles().size());
    block.reset();
    EXPECT_FALSE(spilled->HasTemporaryFile());
    EXPECT_EQ(0, buffers.GetTemporaryFiles().size());

    block = MakeBlock(kMiB, false, buffers);
    orphan = block->GetMemory().shared_from_this();
    auto pin = buffers.Pin(block);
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

TEST_F(BufferPoolTest, SpillStatisticsFollowASpilledBlock) {
  EvictEverything();
  auto& buffers = irs::Runtime::Get().Buffers();
  const auto tag = static_cast<size_t>(MemoryTag::EXTENSION);
  const auto before = buffers.GetMemoryUsageInfo()[tag];
  auto block = MakeBlock(kMiB, false);
  {
    auto& memory = block->GetMemory();
    auto lock = memory.GetLock();
    memory.Unload(lock);
  }
  const auto spilled = buffers.GetMemoryUsageInfo()[tag];
  EXPECT_GT(spilled.evicted_data, before.evicted_data);
  EXPECT_EQ(before.temporary_writes + 1, spilled.temporary_writes);
  EXPECT_EQ(before.size, spilled.size);
  block.reset();
  EXPECT_EQ(before.evicted_data,
            buffers.GetMemoryUsageInfo()[tag].evicted_data);
}

TEST_F(BufferPoolTest, SpillFailureFallsBackToTheObjectCache) {
  StandardBufferManager buffers{(test_dir() / "full").string()};
  buffers.SetSwapLimit(0);
  EvictEverything();
  auto block = MakeBlock(kMiB, false, buffers);
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "other", std::make_shared<CachedObject>(kMiB));
  EXPECT_THROW(EvictFor(kMiB, target), duckdb::OutOfMemoryException);
  EXPECT_FALSE(cache.Get<CachedObject>(target, "other"));
  EXPECT_FALSE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, AFailedSpillPutsTheLimitBack) {
  StandardBufferManager buffers{(test_dir() / "full").string()};
  buffers.SetSwapLimit(0);
  const MemoryLimit limit{16 * kMiB};
  auto& pool = BufferPool::Get();
  const auto dropped = MakeBlock(4 * kMiB, true);
  const auto written = MakeBlock(8 * kMiB, false, buffers);
  const auto before = pool.GetMaxMemory();
  EXPECT_THROW(pool.SetLimit(before - 12 * kMiB, ""),
               duckdb::OutOfMemoryException);
  EXPECT_EQ(before, pool.GetMaxMemory());
  EXPECT_TRUE(dropped->GetMemory().IsUnloaded());
  EXPECT_FALSE(written->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, BlocksAndCachesCloseWhileOthersEvictThem) {
  constexpr int kRounds = 40;
  constexpr int kEvictors = 4;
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
          const auto pin = irs::Runtime::Get().Buffers().Allocate(
            MemoryTag::EXTENSION, 2 * kMiB);
          ++allocated;
        } catch (const duckdb::OutOfMemoryException&) {
        }
      }
    });
  }
  absl::Cleanup finish = [&] { stop = true; };
  for (int round = 0; round != kRounds; ++round) {
    StandardBufferManager buffers{
      (test_dir() / absl::StrCat("closing", round)).string()};
    const duckdb::GlobalObjectCache::Scope scope;
    std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
    for (int i = 0; i != 24; ++i) {
      try {
        if (i % 3 != 2) {
          blocks.push_back(MakeBlock(kMiB / 2, i % 3 == 0, buffers));
          continue;
        }
        auto block = buffers.RegisterUnloadedMemory(
          duckdb::MemoryTag::EXTERNAL_FILE_CACHE, kMiB / 2,
          duckdb::DestroyBufferUpon::KEEP_COPY);
        auto& memory = block->GetMemory();
        const auto pin =
          buffers.CompleteLoad(memory, buffers.PrepareLoad(memory, kMiB / 2));
        blocks.push_back(std::move(block));
      } catch (const duckdb::OutOfMemoryException&) {
      }
      duckdb::GlobalObjectCache::Get().Put(
        duckdb::GlobalObjectCache::Handle{scope}, absl::StrCat("closing", i),
        std::make_shared<CachedObject>(kMiB / 4));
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
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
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
  const MemoryLimit limit{24 * kMiB};
  const auto pin = irs::Runtime::Get().Buffers().Allocate(MemoryTag::EXTENSION,
                                                          16 * kMiB, false);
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

TEST_F(BufferPoolTest, AScopeCloseWaitsForItsEvictedObject) {
  constexpr std::string_view point = "object_cache_before_destroy";
  EvictEverything();
  std::optional<duckdb::GlobalObjectCache::Scope> scope{std::in_place};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Handle target{*scope};
  cache.Put(target, "object", std::make_shared<CachedObject>(kMiB));
  ASSERT_EQ(1, cache.GetEntryCount(target));
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(point));
  auto eviction = std::async(std::launch::async, [&] {
    return cache.EvictToReduceMemory(kMiB, target);
  });
  AwaitParked(point);
  auto close = std::async(std::launch::async, [&] { scope.reset(); });
  EXPECT_TRUE(Waits(close));
  ReleaseParked(point);
  close.get();
  EXPECT_EQ(kMiB, eviction.get());
}

TEST_F(BufferPoolTest, LookupsInACacheDoNotWaitForEachOther) {
  const duckdb::GlobalObjectCache::Scope scope;
  EvictEverything();
  const duckdb::GlobalObjectCache::Handle target{scope};
  auto& cache = duckdb::GlobalObjectCache::Get();
  cache.Put(target, "read", std::make_shared<CachedObject>(kMiB));
  constexpr std::string_view point = "object_cache_hit";
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(point));
  const auto read = [&] { return cache.Get<CachedObject>(target, "read"); };
  auto parked = std::async(std::launch::async, read);
  AwaitParked(point);
  auto beside = std::async(std::launch::async, read);
  EXPECT_EQ(std::future_status::ready,
            beside.wait_for(std::chrono::seconds(5)));
  ReleaseParked(point);
  EXPECT_TRUE(parked.get());
  EXPECT_TRUE(beside.get());
}

TEST_F(BufferPoolTest, EvictionSkipsBusyCachesAndRetriesThemIfNeeded) {
  const duckdb::GlobalObjectCache::Scope first;
  const duckdb::GlobalObjectCache::Scope second;
  EvictEverything();
  const duckdb::GlobalObjectCache::Handle busy{first};
  const duckdb::GlobalObjectCache::Handle other{second};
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
  const MemoryLimit limit{6 * kMiB};
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  auto block = MakeBlock(4 * kMiB, false);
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
  duckdb::Connection con;
  con.context->memory->budget.SetLimit(6 * kMiB);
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

TEST_F(BufferPoolTest, AFullSessionFailsWhileAnotherEvicts) {
  duckdb::Connection full;
  duckdb::Connection other;
  full.context->memory->budget.SetLimit(4 * kMiB);
  other.context->memory->budget.SetLimit(6 * kMiB);
  const auto allocate = [](duckdb::Connection& con, uint64_t bytes) {
    return std::async(std::launch::async, [&con, bytes] {
      return duckdb::BufferAllocator::Get(*con.context).Allocate(bytes);
    });
  };
  const auto held = allocate(full, 3 * kMiB).get();
  const auto block = duckdb::BufferManager::GetBufferManager(*other.context)
                       .Allocate(MemoryTag::EXTENSION, 4 * kMiB, false)
                       .GetBlockHandle();
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kBeforeWrite));
  auto evictor = allocate(other, 3 * kMiB);
  AwaitParked();
  auto refused = allocate(full, 2 * kMiB);
  EXPECT_EQ(std::future_status::ready,
            refused.wait_for(std::chrono::seconds{10}));
  ReleaseParked();
  EXPECT_THROW(refused.get(), duckdb::OutOfMemoryException);
  EXPECT_EQ(3 * kMiB, evictor.get().GetSize());
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
}

TEST_F(BufferPoolTest, ARunningEvictionSparesCachedObjects) {
  const MemoryLimit limit{6 * kMiB};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
  cache.Put(target, "object", std::make_shared<CachedObject>(kMiB));
  auto block = MakeBlock(4 * kMiB, false);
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
  const MemoryLimit limit{6 * kMiB};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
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
  const MemoryLimit limit{6 * kMiB};
  auto& cache = duckdb::GlobalObjectCache::Get();
  const duckdb::GlobalObjectCache::Scope scope;
  const duckdb::GlobalObjectCache::Handle target{scope};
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

TEST_F(BufferPoolTest, ALowerLimitGivesOutNothingWhileItEvicts) {
  constexpr std::string_view kPoint = "eviction_before_look";
  const MemoryLimit limit{12 * kMiB};
  auto& pool = BufferPool::Get();
  const auto block = MakeBlock(6 * kMiB, true);
  const auto target = pool.GetMaxMemory() - 8 * kMiB;
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kPoint));
  auto lowered =
    std::async(std::launch::async, [&] { pool.SetLimit(target, ""); });
  AwaitParked(kPoint);
  EXPECT_TRUE(pool.TryCharge(pool.Root(), MemoryTag::EXTENSION, kMiB));
  ReleaseParked(kPoint);
  lowered.get();
  EXPECT_EQ(target, pool.GetMaxMemory());
  EXPECT_TRUE(block->GetMemory().IsUnloaded());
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

TEST_F(ArenaAllocatorTest, ALargeAllocationGetsAChunkOfItsSize) {
  constexpr auto kLarge =
    duckdb::ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY + kMiB;
  duckdb::ArenaAllocator arena{_allocator};
  arena.Allocate(kLarge);
  EXPECT_EQ(kLarge + sizeof(duckdb::ArenaChunk), arena.AllocationSize());
  EXPECT_EQ(arena.AllocationSize(), _account.Used());
}

TEST_F(ArenaAllocatorTest, WithoutACapacityEveryChunkHasItsAllocationsSize) {
  constexpr auto kHeader = sizeof(duckdb::ArenaChunk);
  duckdb::ArenaAllocator exact{_allocator, 0};
  exact.Allocate(5000);
  exact.Allocate(40);
  exact.Allocate(3 * kMiB + 8);
  const auto size = 5000 + 40 + 3 * kMiB + 8 + 3 * kHeader;
  EXPECT_EQ(size, exact.AllocationSize());
  EXPECT_EQ(size, _account.Used());
  duckdb::ArenaAllocator growing{_allocator};
  exact.Move(growing);
  EXPECT_EQ(size, growing.AllocationSize());
  growing.Allocate(100);
  EXPECT_LE(size + 4 * kMiB, growing.AllocationSize());
}

TEST_F(ArenaAllocatorTest, LargeAllocationsLeaveTheRoomBeforeThemToSmallOnes) {
  constexpr size_t kLarge = 17 * kMiB;
  constexpr size_t kSmall = 104;
  constexpr size_t kPairs = 6;
  duckdb::ArenaAllocator arena{_allocator};
  std::vector<std::pair<duckdb::data_ptr_t, duckdb::data_ptr_t>> pairs;
  for (size_t i = 0; i != kPairs; ++i) {
    auto* large = arena.Allocate(kLarge);
    large[0] = large[kLarge - 1] = static_cast<duckdb::data_t>(i);
    if (i % 3 == 2) {
      arena.ShrinkHead(kLarge / 2);
      large = arena.Allocate(kLarge);
      large[0] = large[kLarge - 1] = static_cast<duckdb::data_t>(i);
    }
    auto* small = arena.Allocate(kSmall);
    std::memset(small, static_cast<int>(i), kSmall);
    pairs.emplace_back(large, small);
  }
  for (size_t i = 0; i != kPairs; ++i) {
    const auto [large, small] = pairs[i];
    EXPECT_EQ(i, large[0]);
    EXPECT_EQ(i, large[kLarge - 1]);
    EXPECT_EQ(kSmall, std::count(small, small + kSmall, i));
  }
  constexpr size_t kLargeOnes = kPairs + kPairs / 3;
  EXPECT_LE(arena.AllocationSize(), kLargeOnes * (kLarge + kKiB) + 16 * kMiB);
  EXPECT_EQ(kPairs * (kLarge + kSmall) + kPairs / 3 * (kLarge - kLarge / 2),
            arena.SizeInBytes());
  EXPECT_EQ(arena.AllocationSize(), _account.Used());
}

TEST_F(ArenaAllocatorTest, TheRoomBeforeALargeAllocationStaysAligned) {
  duckdb::ArenaAllocator arena{_allocator};
  for (const size_t odd : {1, 3, 7}) {
    auto* const text = arena.Allocate(odd);
    arena.Allocate(17 * kMiB);
    auto* const aligned = arena.AllocateAligned(3 * sizeof(uint64_t));
    EXPECT_LT(aligned - text, 1 * kKiB);
    EXPECT_EQ(0, reinterpret_cast<uintptr_t>(aligned) % sizeof(uint64_t));
  }
  EXPECT_EQ(arena.AllocationSize(), _account.Used());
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

TEST_F(ArenaAllocatorTest, MoveJoinsTheChunksOfBothArenas) {
  std::vector<std::pair<std::string, duckdb::string_t>> texts;
  const auto add = [&](duckdb::ArenaAllocator& arena, char letter) {
    for (size_t i = 1; i != 20; ++i) {
      std::string text(i * kKiB, letter);
      const auto kept = arena.MakeString(text);
      texts.emplace_back(std::move(text), kept);
    }
  };
  duckdb::ArenaAllocator to{_allocator};
  duckdb::ArenaAllocator from{_allocator};
  add(to, 'a');
  add(from, 'b');
  EXPECT_NE(nullptr, to.GetHead()->next);
  EXPECT_NE(nullptr, from.GetHead()->next);
  const auto size = to.AllocationSize() + from.AllocationSize();
  const auto used = to.SizeInBytes() + from.SizeInBytes();
  for (int i = 0; i != 2; ++i) {
    from.Move(to);
    EXPECT_TRUE(from.IsEmpty());
    EXPECT_EQ(0, from.AllocationSize());
    EXPECT_EQ(size, to.AllocationSize());
    EXPECT_EQ(used, to.SizeInBytes());
    EXPECT_EQ(size, _account.Used());
  }
  add(to, 'c');
  for (const auto& [text, kept] : texts) {
    ASSERT_EQ(text, kept.AsView());
  }
  to.Destroy();
  EXPECT_EQ(0, _account.Used());
}

}  // namespace
