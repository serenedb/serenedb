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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/notification.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <future>
#include <iresearch/common/enums/destroy_buffer_upon.hpp>
#include <iresearch/common/enums/memory_tag.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/file_buffer.hpp>
#include <iresearch/common/file_open_flags.hpp>
#include <iresearch/common/memory_mapped_file.hpp>
#include <iresearch/common/query_context.hpp>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/parallel/task_executor.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/block.hpp>
#include <iresearch/storage/block_allocator.hpp>
#include <iresearch/storage/buffer/block_handle.hpp>
#include <iresearch/storage/buffer/buffer_pool_reservation.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/in_memory_block_manager.hpp>
#include <iresearch/storage/standard_buffer_manager.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <memory>
#include <optional>
#include <utility>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::Block;
using duckdb::BlockHandle;
using duckdb::BlockMemory;
using duckdb::BlockState;
using duckdb::BufferManager;
using duckdb::data_t;
using duckdb::DestroyBufferUpon;
using duckdb::idx_t;
using duckdb::MemoryTag;
using duckdb::QueryContext;
using duckdb::StandardBufferManager;
using duckdb::Storage;

class BufferManagerPinsTest : public TestBase {};

constexpr idx_t kBlockSize = Storage::DEFAULT_BLOCK_SIZE;

data_t BlockByte(idx_t block) { return static_cast<data_t>(block * 37 + 11); }

std::shared_ptr<BlockHandle> MakeBlock(BufferManager& buffers, idx_t block) {
  auto buffer = buffers.Allocate(MemoryTag::IN_MEMORY_TABLE, kBlockSize, false);
  std::memset(buffer.GetDataMutable(), BlockByte(block), kBlockSize);
  return buffer.GetBlockHandle();
}

template<size_t N>
std::array<std::shared_ptr<BlockHandle>, N> MakeBlocks(BufferManager& buffers) {
  std::array<std::shared_ptr<BlockHandle>, N> blocks;
  for (size_t block = 0; block < N; ++block) {
    blocks[block] = MakeBlock(buffers, block);
  }
  return blocks;
}

void LoadBlock(BufferManager& buffers, BlockMemory& memory, data_t byte) {
  ASSERT_TRUE(memory.TryClaim());
  auto load = buffers.PrepareLoad(memory, kBlockSize);
  std::memset(load.buffer->GetDataMutable(), byte, kBlockSize);
  buffers.CompleteLoad(memory, std::move(load));
  memory.FinishLoad();
}

std::shared_ptr<BlockHandle> MakeCopyBlock(BufferManager& buffers,
                                           idx_t block) {
  auto handle = buffers.RegisterUnloadedMemory(
    MemoryTag::EXTERNAL_FILE_CACHE, kBlockSize, DestroyBufferUpon::KEEP_COPY);
  LoadBlock(buffers, handle->GetMemory(), BlockByte(block));
  return handle;
}

void Unload(BlockMemory& memory) {
  auto lock = memory.GetLock();
  ASSERT_TRUE(memory.CanUnload());
  memory.Unload(lock);
}

void RunPinTasks(idx_t count, const auto& task) {
  duckdb::TaskExecutor executor{irs::Runtime::Get().Scheduler()};
  for (idx_t i = 0; i < count; ++i) {
    executor.ScheduleTask([&task, i] { task(i); }, "PinTestTask");
  }
  executor.WorkOnTasks();
}

class TestMapping final : public duckdb::MemoryMappedFile {
 public:
  TestMapping(data_t* data, idx_t size)
    : MemoryMappedFile{{}, duckdb::FileFlags::FILE_FLAGS_READ, data, size} {}

  void Sync() final {}
  bool Trim(idx_t, idx_t) final { return false; }
  void Close() final {}
};

class MappedBlocks final : public duckdb::InMemoryBlockManager {
 public:
  explicit MappedBlocks(BufferManager& buffers)
    : InMemoryBlockManager{buffers, DEFAULT_BLOCK_ALLOC_SIZE,
                           Storage::DEFAULT_BLOCK_HEADER_SIZE},
      _allocator{duckdb::BlockAllocator::Get()},
      _bytes{
        std::make_unique_for_overwrite<data_t[]>(DEFAULT_BLOCK_ALLOC_SIZE)},
      _mapping{_bytes.get(), DEFAULT_BLOCK_ALLOC_SIZE} {}

  std::unique_ptr<Block> CreateBlock(duckdb::block_id_t block_id,
                                     duckdb::FileBuffer*) final {
    return std::make_unique<Block>(_allocator, block_id, _mapping, 0,
                                   GetBlockSize(), GetBlockHeaderSize());
  }

  void Read(QueryContext, Block& block) final {
    // Mapped blocks already borrow the mapping at construction in SereneDB.
    ASSERT_FALSE(block.OwnsInternalBuffer());
    ASSERT_EQ(block.InternalBuffer(), _bytes.get());
  }

 private:
  duckdb::BlockAllocator& _allocator;
  std::unique_ptr<data_t[]> _bytes;
  TestMapping _mapping;
};

TEST_F(BufferManagerPinsTest, PinsRaceWithEvictionAndReload) {
  constexpr idx_t kBlocks = 64;
  constexpr idx_t kThreads = 8;
  const tests::ScopedSetting threads{"threads",
                                     duckdb::Value::BIGINT(kThreads)};
  tests::EvictEverything();
  auto& buffers = irs::Runtime::Get().Buffers();
  auto blocks = MakeBlocks<kBlocks>(buffers);
  // Half the blocks fit, leaving room for every worker to reserve a load
  // (#2343).
  buffers.SetMemoryLimit(buffers.GetUsedMemory() -
                         (kBlocks - kBlocks / 2) * kBlockSize);

  std::atomic<idx_t> wrong{0};
  RunPinTasks(kThreads, [&](idx_t thread) {
    idx_t mismatches = 0;
    for (idx_t i = 0; i < 4000; ++i) {
      const auto block = (thread * 13 + i * (i % 3 == 0 ? 1 : 7)) % kBlocks;
      auto pin = buffers.Pin(blocks[block]);
      const auto expected = BlockByte(block);
      mismatches +=
        pin.Ptr()[0] != expected || pin.Ptr()[kBlockSize - 1] != expected;
    }
    wrong += mismatches;
  });
  ASSERT_EQ(wrong.load(), 0);
  for (const auto& block : blocks) {
    ASSERT_EQ(block->GetMemory().GetReaders(), 0);
  }
}

TEST_F(BufferManagerPinsTest, PinOutlivesTheLastOwner) {
  auto& buffers = irs::Runtime::Get().Buffers();
  auto block = MakeBlock(buffers, 1);
  const auto used = buffers.GetUsedMemory();
  auto pin = buffers.Pin(block);
  ASSERT_EQ(pin.GetBlockHandle(), block);

  block.reset();
  ASSERT_FALSE(pin.GetBlockHandle());
  ASSERT_EQ(pin.Ptr()[0], BlockByte(1));
  ASSERT_EQ(pin.Ptr()[kBlockSize - 1], BlockByte(1));
  ASSERT_EQ(buffers.GetUsedMemory(), used);

  pin.Destroy();
  ASSERT_LT(buffers.GetUsedMemory(), used);
}

TEST_F(BufferManagerPinsTest, AppliesDestroyOnUnpinToAnExistingPin) {
  auto& buffers = irs::Runtime::Get().Buffers();
  auto block = MakeBlock(buffers, 2);
  auto pin = buffers.Pin(block);
  const auto used = buffers.GetUsedMemory();
  block->GetMemory().SetDestroyBufferUpon(DestroyBufferUpon::UNPIN);
  pin.Destroy();
  ASSERT_EQ(block->GetMemory().GetState(), BlockState::BLOCK_UNLOADED);
  ASSERT_LT(buffers.GetUsedMemory(), used);
}

TEST_F(BufferManagerPinsTest, WritesOneTemporaryCopyOnlyIfItFits) {
  std::optional<tests::ScopedSetting> spill;
  StandardBufferManager buffers{
    (test_dir() / "buffer_manager_room_tmp").string()};
  const auto writes = [&] {
    return buffers
      .GetMemoryUsageInfo()[std::to_underlying(MemoryTag::EXTERNAL_FILE_CACHE)]
      .temporary_writes;
  };
  for (const bool room : {true, false}) {
    if (!room) {
      spill.emplace("external_file_cache_spill_size",
                    duckdb::Value{absl::StrCat(kBlockSize - 1, "B")});
    }
    const auto written = writes();
    auto block = MakeCopyBlock(buffers, 3);
    auto& memory = block->GetMemory();
    for (idx_t round = 0; round < 3; ++round) {
      Unload(memory);
      ASSERT_EQ(memory.HasTemporaryFile(), room);
      ASSERT_EQ(buffers.GetUsedSwap() > 0, room);
      auto pin = buffers.Pin(block);
      ASSERT_EQ(pin.IsValid(), room);
      if (!room) {
        break;
      }
      ASSERT_EQ(pin.Ptr()[0], BlockByte(3));
      ASSERT_EQ(pin.Ptr()[kBlockSize - 1], BlockByte(3));
      ASSERT_TRUE(memory.HasTemporaryFile());
    }
    ASSERT_EQ(writes() - written, room ? 1 : 0);
    block.reset();
    ASSERT_EQ(buffers.GetUsedSwap(), 0);
  }
}

TEST_F(BufferManagerPinsTest, LowerSwapLimitRemovesCopiesButNoData) {
  StandardBufferManager buffers{
    (test_dir() / "buffer_manager_limit_tmp").string()};
  auto data = MakeBlock(buffers, 5);
  auto copy = MakeCopyBlock(buffers, 3);
  Unload(data->GetMemory());
  const auto spilled = buffers.GetUsedSwap();
  ASSERT_GT(spilled, 0);
  Unload(copy->GetMemory());
  const auto used = buffers.GetUsedSwap();
  ASSERT_GT(used, spilled);

  ASSERT_THROW(buffers.SetSwapLimit(spilled - 1), duckdb::OutOfMemoryException);
  ASSERT_EQ(buffers.GetUsedSwap(), used);

  buffers.SetSwapLimit(spilled);
  ASSERT_EQ(buffers.GetUsedSwap(), spilled);
  ASSERT_EQ(buffers.Pin(data).Ptr()[0], BlockByte(5));
}

TEST_F(BufferManagerPinsTest, DiscardDropsBufferAndCopyAndAllowsReload) {
  StandardBufferManager buffers{
    (test_dir() / "buffer_manager_discard_tmp").string()};
  auto block = MakeCopyBlock(buffers, 5);
  auto& memory = block->GetMemory();
  Unload(memory);
  ASSERT_TRUE(memory.HasTemporaryFile());
  ASSERT_EQ(buffers.Pin(block).Ptr()[kBlockSize - 1], BlockByte(5));
  const auto used = buffers.GetUsedMemory();
  buffers.Discard(memory);
  ASSERT_EQ(memory.GetState(), BlockState::BLOCK_UNLOADED);
  ASSERT_FALSE(memory.HasTemporaryFile());
  ASSERT_EQ(buffers.GetUsedSwap(), 0);
  ASSERT_LT(buffers.GetUsedMemory(), used);
  ASSERT_FALSE(buffers.Pin(block).IsValid());
  ASSERT_FALSE(memory.IsLoading());

  LoadBlock(buffers, memory, BlockByte(6));
  ASSERT_EQ(memory.GetState(), BlockState::BLOCK_LOADED);
  ASSERT_EQ(buffers.GetUsedMemory(), used);
  {
    auto again = buffers.Pin(block);
    ASSERT_EQ(again.Ptr()[kBlockSize - 1], BlockByte(6));
    buffers.Discard(memory);
    ASSERT_EQ(memory.GetState(), BlockState::BLOCK_LOADED);
  }
  ASSERT_EQ(memory.GetState(), BlockState::BLOCK_UNLOADED);
  ASSERT_LT(buffers.GetUsedMemory(), used);
}

TEST_F(BufferManagerPinsTest,
       ClientDelegatesLoadsAllocationsAndDiscardsToRuntime) {
  duckdb::Connection con;
  auto& buffers = BufferManager::GetBufferManager(*con.context);
  auto& runtime = irs::Runtime::Get().Buffers();
  ASSERT_NE(&buffers, &runtime);
  const auto swap = runtime.GetUsedSwap();
  auto block = MakeCopyBlock(buffers, 7);
  auto& memory = block->GetMemory();
  Unload(memory);
  ASSERT_TRUE(memory.HasTemporaryFile());
  ASSERT_TRUE(memory.TryClaim());
  {
    auto loaded = buffers.LoadClaimed(QueryContext{}, block);
    memory.FinishLoad();
    ASSERT_EQ(loaded.Ptr()[kBlockSize - 1], BlockByte(7));
  }
  buffers.Discard(memory);
  ASSERT_FALSE(memory.HasTemporaryFile());
  ASSERT_EQ(runtime.GetUsedSwap(), swap);

  const auto used = runtime.GetUsedMemory();
  auto temporary = MakeBlock(buffers, 1);
  {
    auto pin = buffers.Pin(temporary);
    ASSERT_TRUE(pin.IsValid());
    ASSERT_EQ(pin.Ptr()[kBlockSize - 1], BlockByte(1));
    ASSERT_GT(runtime.GetUsedMemory(), used);
  }
  temporary.reset();
  ASSERT_EQ(runtime.GetUsedMemory(), used);
}

TEST_F(BufferManagerPinsTest, ClaimAnnouncesTheBlocksBehindItUntilTheLoadEnds) {
  auto& buffers = irs::Runtime::Get().Buffers();
  const auto block = buffers.RegisterUnloadedMemory(
    MemoryTag::EXTERNAL_FILE_CACHE, kBlockSize, DestroyBufferUpon::EVICTION);
  auto& memory = block->GetMemory();
  EXPECT_EQ(memory.ClaimedBehind(), 0);
  ASSERT_TRUE(memory.TryClaim(BlockMemory::MAX_BEHIND));
  EXPECT_FALSE(memory.TryClaim());
  EXPECT_EQ(memory.ClaimedBehind(), BlockMemory::MAX_BEHIND);
  memory.Kick();
  EXPECT_EQ(memory.ClaimedBehind(), BlockMemory::MAX_BEHIND);
  auto waiter = std::async(std::launch::async, [&] { memory.WaitForLoad(); });
  for (int kick = 0; kick != 100; ++kick) {
    EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds{1}),
              std::future_status::timeout);
    memory.Kick();
    EXPECT_EQ(memory.ClaimedBehind(), BlockMemory::MAX_BEHIND);
  }
  std::array<std::future<void>, 4> kickers;
  for (auto& kicker : kickers) {
    kicker = std::async(std::launch::async, [&] {
      for (int kick = 0; kick != 10'000; ++kick) {
        memory.Kick();
      }
    });
  }
  for (auto& kicker : kickers) {
    kicker.get();
  }
  EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds{1}),
            std::future_status::timeout);
  EXPECT_EQ(memory.ClaimedBehind(), BlockMemory::MAX_BEHIND);
  memory.FinishLoad();
  waiter.get();
  EXPECT_FALSE(memory.IsLoading());
  EXPECT_EQ(memory.ClaimedBehind(), 0);
}

TEST_F(BufferManagerPinsTest, ClaimOnAnAlreadyLoadedBlockPinsTheSameBuffer) {
  auto& buffers = irs::Runtime::Get().Buffers();
  auto block = MakeBlock(buffers, 9);
  auto& memory = block->GetMemory();
  const auto loaded = buffers.Pin(block).Ptr();
  ASSERT_TRUE(memory.TryClaim());
  {
    auto pin = buffers.LoadClaimed(QueryContext{}, block);
    memory.FinishLoad();
    ASSERT_EQ(pin.Ptr(), loaded);
    ASSERT_EQ(pin.Ptr()[kBlockSize - 1], BlockByte(9));
  }
  ASSERT_FALSE(memory.IsLoading());
  ASSERT_EQ(memory.GetState(), BlockState::BLOCK_LOADED);
}

TEST_F(BufferManagerPinsTest, OwnerReleaseRacesWithUnpinWithoutLeakingMemory) {
  constexpr idx_t kRounds = 2000;
  const tests::ScopedSetting threads{"threads", duckdb::Value::BIGINT(2)};
  auto& buffers = irs::Runtime::Get().Buffers();
  const auto used = buffers.GetUsedMemory();
  std::atomic<idx_t> wrong{0};
  for (idx_t round = 0; round < kRounds; ++round) {
    auto block = MakeBlock(buffers, round);
    auto pin = buffers.Pin(block);
    RunPinTasks(2, [&](idx_t task) {
      if (task == 0) {
        wrong += pin.Ptr()[0] != BlockByte(round);
        pin.Destroy();
      } else {
        block.reset();
      }
    });
  }
  ASSERT_EQ(wrong.load(), 0);
  ASSERT_EQ(buffers.GetUsedMemory(), used);
}

TEST_F(BufferManagerPinsTest, EvictionAtTheLimitFreesOwnedMemory) {
  tests::EvictEverything();
  auto& buffers = irs::Runtime::Get().Buffers();
  MappedBlocks blocks{buffers};
  // RegisterBlock now requires the allocation size even for a zero-charge
  // mapping.
  auto mapped = blocks.RegisterBlock(0, blocks.GetBlockAllocSize());
  mapped->GetMemory().SetMemoryUsage(0);
  {
    auto pin = buffers.Pin(mapped);
    ASSERT_TRUE(pin.IsValid());
  }
  auto evictable =
    buffers.Allocate(MemoryTag::IN_MEMORY_TABLE, kBlockSize, true)
      .GetBlockHandle();
  buffers.SetMemoryLimit(buffers.GetUsedMemory());
  auto pin = buffers.Allocate(MemoryTag::IN_MEMORY_TABLE, kBlockSize, false);
  ASSERT_LE(buffers.GetUsedMemory(), buffers.GetMaxMemory());
  ASSERT_TRUE(evictable->GetMemory().IsUnloaded());
}

TEST_F(BufferManagerPinsTest, ConcurrentPinsWaitForRepeatedReloads) {
  constexpr idx_t kBlocks = 2;
  constexpr idx_t kThreads = 32;
  const tests::ScopedSetting threads{"threads",
                                     duckdb::Value::BIGINT(kThreads)};
  auto& buffers = irs::Runtime::Get().Buffers();
  auto blocks = MakeBlocks<kBlocks>(buffers);
  std::atomic<bool> done{false};
  auto evictor = std::async(std::launch::async, [&] {
    for (idx_t i = 0; !done.load(); ++i) {
      auto& memory = blocks[i % kBlocks]->GetMemory();
      auto lock = memory.GetLock();
      if (memory.CanUnload()) {
        memory.Unload(lock);
      }
    }
  });
  // Stop the evictor even if a pin task throws before the normal join.
  absl::Cleanup stop = [&] { done = true; };
  std::atomic<idx_t> wrong{0};
  RunPinTasks(kThreads, [&](idx_t thread) {
    for (idx_t i = 0; i < 2000; ++i) {
      const auto block = (thread + i) % kBlocks;
      auto pin = buffers.Pin(blocks[block]);
      wrong += pin.Ptr()[0] != BlockByte(block);
    }
  });
  std::move(stop).Invoke();
  evictor.get();
  ASSERT_EQ(wrong.load(), 0);
}

#ifdef SDB_FAULT_INJECTION
TEST_F(BufferManagerPinsTest, ConcurrentPinsShareOneTemporaryRead) {
  auto& buffers = irs::Runtime::Get().Buffers();
  auto block = MakeBlock(buffers, 7);
  auto& memory = block->GetMemory();
  Unload(memory);
  const auto reads = [&] {
    return buffers
      .GetMemoryUsageInfo()[std::to_underlying(MemoryTag::IN_MEMORY_TABLE)]
      .temporary_reads;
  };
  const auto before = reads();
  absl::Notification started;
  std::future<data_t> loader;
  std::future<data_t> waiter;
  // Release the parked loader before either future joins on a failed assertion.
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm("block_load_before_loaded"));
  loader =
    std::async(std::launch::async, [&] { return buffers.Pin(block).Ptr()[0]; });
  while (!duckdb::FaultPoints::Armed("block_load_before_loaded:parked")) {
    ASSERT_EQ(loader.wait_for(std::chrono::milliseconds{1}),
              std::future_status::timeout);
  }
  waiter = std::async(std::launch::async, [&] {
    started.Notify();
    return buffers.Pin(block).Ptr()[0];
  });
  // Thread startup time must not satisfy the blocked pin check.
  started.WaitForNotification();
  ASSERT_EQ(waiter.wait_for(std::chrono::milliseconds{200}),
            std::future_status::timeout);
  ASSERT_TRUE(memory.IsLoading());
  ASSERT_TRUE(duckdb::FaultPoints::Arm("block_load_before_loaded:release"));
  ASSERT_EQ(loader.get(), BlockByte(7));
  ASSERT_EQ(waiter.get(), BlockByte(7));
  ASSERT_EQ(reads() - before, 1);
  ASSERT_FALSE(memory.IsLoading());
}
#endif

}  // namespace
