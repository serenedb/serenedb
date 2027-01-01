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

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/block_size.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"

namespace duckdb::cache_test {
namespace {

class CachePinningTest : public TestBase {};

constexpr uint8_t BlockByte(idx_t block) {
  return static_cast<uint8_t>((block * 7 + 1) & 0xFF);
}

TEST_F(CachePinningTest, ConcurrentReadsOfSpilledBlocks) {
  const tests::WorkerThreads threads{8};
  const tests::MemoryLimit limit{32 * BLOCK};
  ExternalFileCache cache;
  auto file = cache.CreateUnbackedFile("memory://spilled.bin");
  constexpr idx_t kBlocks = 128;
  AppendBlocks(file, kBlocks, BlockByte);
  for (idx_t block = 0; block < kBlocks; ++block) {
    cache.Pin(*file, block);
  }
  for (const idx_t readers : {1U, 8U}) {
    const auto reads = cache.GetStatistics().spill_reads;
    TaskExecutor executor{irs::Runtime::Get().Scheduler()};
    for (idx_t reader = 0; reader < readers; ++reader) {
      executor.ScheduleTask(
        [&, reader] {
          uint64_t seed = reader * 7919 + 1;
          for (int i = 0; i < 64; ++i) {
            seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
            const auto block = (seed >> 33) % kBlocks;
            auto pin = cache.Pin(*file, block);
            EXPECT_EQ(pin.Ptr()[BLOCK - 1], BlockByte(block));
          }
        },
        "ReadSpilled");
    }
    executor.WorkOnTasks();
    EXPECT_GT(cache.GetStatistics().spill_reads, reads);
  }
}

TEST_F(CachePinningTest, SharedAndDistinctMemorySourceAndBufferPins) {
  constexpr idx_t kThreads = 8;
  const tests::WorkerThreads threads{kThreads};
  auto& buffers = irs::Runtime::Get().Buffers();
  CountingSourceFileSystem fs;
  TestFile source(test_dir() / "source.bin", kThreads * BLOCK);
  ExternalFileCache cache;
  auto remote = source.Open(cache, fs);
  cache.PinRange(*remote, 0, kThreads * BLOCK);
  auto memory = cache.CreateUnbackedFile("memory://pins.bin");
  AppendBlocks(memory, kThreads, BlockByte);
  std::vector<std::shared_ptr<BlockHandle>> handles;
  for (idx_t block = 0; block < kThreads; ++block) {
    auto pin = buffers.Allocate(MemoryTag::IN_MEMORY_TABLE, BLOCK, false);
    std::memset(pin.GetDataMutable(), BlockByte(block), BLOCK);
    handles.push_back(pin.GetBlockHandle());
  }
  for (const bool shared : {true, false}) {
    TaskExecutor executor{irs::Runtime::Get().Scheduler()};
    for (idx_t thread = 0; thread < kThreads; ++thread) {
      executor.ScheduleTask(
        [&, thread] {
          const auto block = shared ? 0 : thread;
          auto handle = handles[block];
          for (int i = 0; i < 1024; ++i) {
            EXPECT_EQ(cache.Pin(*remote, block).Ptr()[0],
                      ExpectedByte(block * BLOCK));
            EXPECT_EQ(cache.Pin(*memory, block).Ptr()[0], BlockByte(block));
            EXPECT_EQ(buffers.Pin(handle).Ptr()[0], BlockByte(block));
          }
        },
        "SharedPins");
    }
    executor.WorkOnTasks();
  }
}

TEST_F(CachePinningTest, ConcurrentAllocationAndRelease) {
  const tests::WorkerThreads threads{8};
  auto& buffers = irs::Runtime::Get().Buffers();
  const auto before = buffers.GetUsedMemory();
  TaskExecutor executor{irs::Runtime::Get().Scheduler()};
  for (idx_t thread = 0; thread < 8; ++thread) {
    executor.ScheduleTask(
      [&, thread] {
        for (int i = 0; i < 128; ++i) {
          auto pin = buffers.Allocate(MemoryTag::HASH_TABLE, BLOCK, true);
          pin.GetDataMutable()[0] = BlockByte(thread);
          EXPECT_EQ(pin.Ptr()[0], BlockByte(thread));
        }
      },
      "AllocateAndRelease");
  }
  executor.WorkOnTasks();
  EXPECT_EQ(buffers.GetUsedMemory(), before);
}

TEST_F(CachePinningTest, CompleteColdRangeWithAndWithoutPrefetch) {
  constexpr idx_t kBlocks = 64;
  const tests::WorkerThreads threads{4};
  CountingSourceFileSystem fs;
  fs.Throttle(absl::Milliseconds(1), 0);
  TestFile source(test_dir() / "slow.bin", kBlocks * BLOCK);
  ExternalFileCache cache;
  for (const bool prefetch : {true, false}) {
    auto file = source.Open(cache, fs, prefetch ? "prefetched" : "pinned");
    if (prefetch) {
      cache.Prefetch(*file, 0, kBlocks * BLOCK);
      ASSERT_TRUE(HoldsExpectedBytes(cache.Pin(*file, 0), 0));
    }
    auto pins = cache.PinRange(*file, 0, kBlocks * BLOCK);
    ASSERT_EQ(pins.size(), kBlocks);
    for (idx_t block = 0; block < kBlocks; ++block) {
      EXPECT_EQ(pins[block].Ptr()[0], ExpectedByte(block * BLOCK));
    }
    EXPECT_FALSE(fs.TakeReads().empty());
  }
}

}  // namespace
}  // namespace duckdb::cache_test
