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
#include "iresearch/io/buffer/standard_manager.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"

namespace duckdb::cache_test {
namespace {

class ExternalCacheSpillTest : public FileCacheTest {};

TEST_F(ExternalCacheSpillTest, RemoteBlocksReloadFromSwap) {
  const auto directory = irs::Runtime::Get().Buffers().GetTemporaryDirectory();

  const tests::MemoryLimit limit_memory{8 * BLOCK};

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_remote_copies.bin",
                32 * BLOCK);
  const auto before = cache.GetStatistics();
  auto cached = file.Open(cache, fs);

  for (idx_t block = 0; block < 32; block++) {
    cache.Pin(*cached, block);
  }
  ASSERT_EQ(fs.ReadCount(), 32);
  ASSERT_GT(cache.GetStatistics().spilled, before.spilled);
  ASSERT_GT(cache.GetStatistics().evictions, before.evictions);
  ASSERT_EQ(CountFiles(directory, ".block"), 0);
  for (idx_t round = 0; round < 3; round++) {
    for (idx_t block = 0; block < 32; block++) {
      auto pin = cache.Pin(*cached, block);
      ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
    }
  }
  ASSERT_EQ(fs.ReadCount(), 32);
  ASSERT_GT(cache.GetStatistics().spill_reads, before.spill_reads);
  ASSERT_LE(cache.GetStatistics().spilled - before.spilled, 32);

  cached.reset();
  cache.ForgetFile(file.path);
  auto& buffer_manager = irs::Runtime::Get().Buffers();
  ASSERT_EQ(cache.GetStatistics().used, 0);
  ASSERT_EQ(buffer_manager.GetUsedSwap(), 0);
}

TEST_F(ExternalCacheSpillTest, PartialTailUsesOnlyItsAllocation) {
  const auto directory = irs::Runtime::Get().Buffers().GetTemporaryDirectory();

  const tests::MemoryLimit limit_memory{8 * BLOCK};

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_tail.bin", 32 * BLOCK + 1000);
  auto cached = file.Open(cache, fs);
  const auto tail_memory = BufferManager::GetAllocSize(1000);
  ASSERT_LT(tail_memory, BLOCK);

  {
    auto tail = cache.Pin(*cached, 32);
    ASSERT_EQ(tail.Size(), 1000);
    ASSERT_TRUE((HoldsExpectedBytesAt(tail, 32 * BLOCK)));
  }
  ASSERT_EQ(cache.GetStatistics().used, tail_memory);
  ASSERT_EQ(fs.ReadCount(), 1);

  cache.MarkUnused(*cached, 32 * BLOCK, 1000);
  for (idx_t round = 0; round < 2; round++) {
    for (idx_t block = 0; block < 32; block++) {
      auto pin = cache.Pin(*cached, block);
      ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
    }
  }
  ASSERT_EQ(fs.ReadCount(), 33);
  ASSERT_EQ(CountFiles(directory, ".block"), 0);
  auto tail = cache.Pin(*cached, 32);
  ASSERT_EQ(tail.Size(), 1000);
  ASSERT_TRUE((HoldsExpectedBytesAt(tail, 32 * BLOCK)));
  ASSERT_EQ(fs.ReadCount(), 33);

  TestFile tiny(test_dir() / "external_file_cache_tiny.bin", 47);
  auto tiny_cached = tiny.Open(cache, fs);
  const auto before = cache.GetStatistics().used;
  auto bytes = cache.Pin(*tiny_cached, 0);
  ASSERT_EQ(bytes.Size(), 47);
  ASSERT_TRUE((HoldsExpectedBytesAt(bytes, 0)));
  ASSERT_LE(cache.GetStatistics().used,
            before + BufferManager::GetAllocSize(47));
}

TEST_F(ExternalCacheSpillTest, ZeroSpillSizeDropsBlocks) {
  const tests::MemoryLimit limit_memory{8 * BLOCK};

  const SpillSize no_copies{0};
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_no_copies.bin", 32 * BLOCK);
  const auto before = cache.GetStatistics().spilled;
  auto cached = file.Open(cache, fs);
  for (idx_t round = 0; round < 2; round++) {
    for (idx_t block = 0; block < 32; block++) {
      ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, block), block)));
    }
  }
  ASSERT_GT(fs.ReadCount(), 32);
  ASSERT_EQ(cache.GetStatistics().spilled, before);
  ASSERT_EQ(irs::Runtime::Get().Buffers().GetUsedSwap(), 0);
}

TEST_F(ExternalCacheSpillTest, DisabledSpillDropsBlocks) {
  const tests::MemoryLimit limit_memory{8 * BLOCK};

  const tests::ScopedSetting no_spill{"external_file_cache_spill",
                                      Value::BOOLEAN(false)};
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_spill_off.bin", 32 * BLOCK);
  const auto before = cache.GetStatistics().spilled;
  auto cached = file.Open(cache, fs);
  for (idx_t round = 0; round < 2; round++) {
    for (idx_t block = 0; block < 32; block++) {
      ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*cached, block), block)));
    }
  }
  ASSERT_GT(fs.ReadCount(), 32);
  ASSERT_EQ(cache.GetStatistics().spilled, before);
  ASSERT_EQ(irs::Runtime::Get().Buffers().GetUsedSwap(), 0);
}

TEST_F(ExternalCacheSpillTest, FullSwapOrLocalFileRefetchesBlocks) {
  for (const bool local : {false, true}) {
    const tests::MemoryLimit limit_memory{8 * BLOCK};

    auto& buffers = irs::Runtime::Get().Buffers();
    const auto before = buffers.GetMaxSwap();
    absl::Cleanup reset = [&] { buffers.SetSwapLimit(before); };
    if (!local) {
      buffers.SetSwapLimit(2 * BLOCK);
    }
    CountingSourceFileSystem fs;
    ExternalFileCache cache;
    TestFile file(test_dir() / "external_file_cache_dropped.bin", 32 * BLOCK);
    auto cached = file.Open(cache, fs, "v1", local);

    for (idx_t round = 0; round < 2; round++) {
      for (idx_t block = 0; block < 32; block++) {
        auto pin = cache.Pin(*cached, block);
        ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
      }
    }
    ASSERT_GT(fs.ReadCount(), 32);
    ASSERT_LE(irs::Runtime::Get().Buffers().GetUsedSwap(), 2 * BLOCK);
    ASSERT_LE(cache.GetStatistics().used, 8 * BLOCK);
  }
}

TEST_F(ExternalCacheSpillTest, UnbackedBlocksReloadWithoutFetching) {
  const auto directory = irs::Runtime::Get().Buffers().GetTemporaryDirectory();

  const tests::MemoryLimit limit_memory{8 * BLOCK};

  ExternalFileCache cache;
  const auto before = cache.GetStatistics().spilled;
  auto file = cache.CreateUnbackedFile("memory://unbacked.bin");
  AppendBlocks(file, 32, [](idx_t block) { return block + 1; });
  ASSERT_GT(cache.GetStatistics().spilled, before);
  ASSERT_EQ(CountFiles(directory, ".block"), 0);
  const auto fetches = cache.GetStatistics().fetches;
  ASSERT_EQ(file->ReadAhead(0, 32 * BLOCK, BLOCK), 32 * BLOCK);
  ASSERT_EQ(cache.GetStatistics().fetches, fetches);
  for (idx_t round = 0; round < 2; round++) {
    for (idx_t block = 0; block < 32; block++) {
      auto pin = cache.Pin(*file, block);
      ASSERT_EQ(pin.Ptr()[0], block + 1);
      ASSERT_EQ(pin.Ptr()[BLOCK - 1], block + 1);
    }
  }
  file.reset();
  ASSERT_EQ(cache.GetStatistics().used, 0);
  ASSERT_EQ(irs::Runtime::Get().Buffers().GetUsedSwap(), 0);
}

TEST_F(ExternalCacheSpillTest, RemoteMemoryFloorUnderOperatorPressure) {
  const tests::MemoryLimit limit_memory{64 * BLOCK};
  const tests::WorkerThreads workers{1};

  auto& pool = BufferPool::Get();
  pool.SetExternalFileCacheMinMemory(256 * 1024);
  absl::Cleanup restore = [&] {
    pool.SetExternalFileCacheMinMemory(DConstants::INVALID_INDEX);
  };
  EXPECT_EQ(pool.GetExternalFileCacheMinMemory(), 256 * 1024);
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile remote_file(test_dir() / "external_file_cache_min_memory_remote.bin",
                       6 * BLOCK);
  TestFile local_file(test_dir() / "external_file_cache_min_memory_local.bin",
                      BLOCK);
  auto remote = remote_file.Open(cache, fs);
  auto local = local_file.Open(cache, fs, "v1", true);
  auto& buffer_manager = irs::Runtime::Get().Buffers();

  constexpr auto kMetadataBudget = BLOCK / 2;
  buffer_manager.SetMemoryLimit(pool.GetUsedMemory() + 8 * BLOCK +
                                kMetadataBudget);
  const auto loaded = [&](const std::shared_ptr<InputFile>& file,
                          idx_t blocks) {
    idx_t result = 0;
    for (idx_t block = 0; block < blocks; block++) {
      result += !cache.TryPinRange(*file, block * BLOCK, BLOCK).empty();
    }
    return result;
  };
  const auto allocate = [&] {
    return buffer_manager.Allocate(
      MemoryTag::HASH_TABLE, BLOCK - Storage::DEFAULT_BLOCK_HEADER_SIZE, false);
  };

  for (idx_t block = 0; block < 6; block++) {
    cache.Pin(*remote, block);
  }
  cache.Pin(*local, 0);
  const auto spillable = allocate().GetBlockHandle();
  std::vector<BufferHandle> pinned;
  pinned.push_back(allocate());
  ASSERT_EQ(loaded(local, 1), 0);
  ASSERT_EQ(loaded(remote, 6), 6);

  for (idx_t i = 0; i < 4; i++) {
    pinned.push_back(allocate());
  }
  ASSERT_EQ(loaded(remote, 6), 2);
  ASSERT_FALSE((spillable->GetMemory().IsUnloaded()));

  pinned.push_back(allocate());
  ASSERT_TRUE((spillable->GetMemory().IsUnloaded()));
  ASSERT_EQ(loaded(remote, 6), 2);

  pinned.push_back(allocate());
  ASSERT_EQ(loaded(remote, 6), 1);

  pool.SetExternalFileCacheMinMemory(0);
  ASSERT_EQ(pool.GetExternalFileCacheMinMemory(), 0);
  pool.SetExternalFileCacheMinMemory(DConstants::INVALID_INDEX);
  ASSERT_EQ(pool.GetExternalFileCacheMinMemory(), pool.GetMaxMemory() / 20);
}

TEST_F(ExternalCacheSpillTest, PoolReclaimsFileBlocks) {
  CountingSourceFileSystem fs;

  const tests::MemoryLimit limit_memory{64ULL * 1024 * 1024};
  ExternalFileCache cache;
  constexpr idx_t FULL = BlockCountOf(16 * 1024 * 1024);
  TestFile file(test_dir() / "external_file_cache_shrink.bin", FULL * BLOCK);
  auto cached = file.Open(cache, fs);
  for (idx_t block = 0; block < FULL; block++) {
    cache.Pin(*cached, block);
  }
  const auto filled = cache.GetStatistics().used;
  ASSERT_EQ(filled, FULL * BLOCK);

  auto& buffer_manager = irs::Runtime::Get().Buffers();
  std::vector<BufferHandle> buffers;
  for (idx_t i = 0; i < 14; i++) {
    buffers.push_back(buffer_manager.Allocate(MemoryTag::IN_MEMORY_TABLE,
                                              4ULL * 1024ULL * 1024ULL));
  }
  ASSERT_LT(cache.GetStatistics().used, filled);
  buffers.clear();
  for (idx_t block = 0; block < FULL; block++) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
}

TEST_F(ExternalCacheSpillTest, DroppingUnbackedFileReleasesMemory) {
  ExternalFileCache cache;
  for (idx_t round = 0; round < 2; round++) {
    auto file = cache.CreateUnbackedFile("memory://dropped.bin");
    AppendBlocks(file, 32, [](idx_t block) { return block + 1; });
    ASSERT_EQ(cache.GetStatistics().used, 32 * BLOCK);
    file.reset();
    ASSERT_EQ(cache.GetStatistics().used, 0);
  }
}

TEST_F(ExternalCacheSpillTest, ConcurrentPinsAndEvictions) {
  constexpr idx_t BLOCKS = 1024;
  for (const bool copies : {false, true}) {
    const tests::MemoryLimit limit_memory{256 * BLOCK};
    const tests::ScopedSetting spill{"external_file_cache_spill",
                                     Value::BOOLEAN(copies)};

    CountingSourceFileSystem fs;
    ExternalFileCache cache;
    TestFile file(test_dir() / "external_file_cache_stress.bin",
                  BLOCKS * BLOCK);
    auto cached = file.Open(cache, fs);

    std::atomic<idx_t> wrong{0};
    TaskExecutor executor(irs::Runtime::Get().Scheduler());
    for (idx_t t = 0; t < 16; t++) {
      executor.ScheduleTask(
        [&, t] {
          uint64_t seed = t * 7919 + 1;
          try {
            for (idx_t i = 0; i < 400; i++) {
              seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
              const auto block = (seed >> 33) % BLOCKS;
              if (i % 3 == 0) {
                auto pins = cache.TryPinRange(*cached, block * BLOCK, BLOCK);
                if (!pins.empty() && !HoldsExpectedBytes(pins[0], block)) {
                  wrong++;
                }
                continue;
              }
              if (i % 7 == 0) {
                cache.Prefetch(*cached, block * BLOCK, 4 * BLOCK);
              }
              if (i % 11 == 0) {
                auto pins = cache.PinRange(*cached, block * BLOCK, 3 * BLOCK);
                for (idx_t j = 0; j < pins.size(); j++) {
                  wrong += !HoldsExpectedBytes(pins[j], block + j);
                }
                continue;
              }
              auto pin = cache.Pin(*cached, block);
              if (!HoldsExpectedBytes(pin, block)) {
                wrong++;
              }
            }
          } catch (std::exception&) {
            wrong++;
          }
        },
        "ExternalFileCacheTestTask");
    }
    executor.WorkOnTasks();
    ASSERT_EQ(wrong, 0);
  }
}

TEST_F(ExternalCacheSpillTest, ConcurrentHotBlockPins) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile hot(test_dir() / "external_file_cache_hot.bin", BLOCK);
  auto file = hot.Open(cache, fs);
  cache.Pin(*file, 0);
  const auto before = cache.GetStatistics();
  constexpr idx_t TASKS = 8;
  constexpr idx_t PINS = 10000;
  std::atomic<idx_t> wrong{0};
  TaskExecutor executor(irs::Runtime::Get().Scheduler());
  for (idx_t task = 0; task < TASKS; task++) {
    executor.ScheduleTask(
      [&] {
        for (idx_t i = 0; i < PINS; i++) {
          auto pin = cache.Pin(*file, 0);
          if (pin.Ptr()[0] != ExpectedByte(0) ||
              pin.Ptr()[BLOCK - 1] != ExpectedByte(BLOCK - 1)) {
            wrong++;
          }
        }
      },
      "ExternalFileCacheTestTask");
  }
  executor.WorkOnTasks();
  ASSERT_EQ(wrong, 0);
  const auto after = cache.GetStatistics();
  ASSERT_EQ(after.misses, before.misses);
  file.reset();
  cache.ForgetFile(hot.path);
  ASSERT_EQ(cache.GetStatistics().used, 0);
}

TEST_F(ExternalCacheSpillTest, GrowingInMemoryFile) {
  const tests::MemoryLimit limit_memory{16 * BLOCK};

  ExternalFileCache cache;
  auto file = cache.CreateUnbackedFile("memory://growing.bin");
  constexpr idx_t BLOCKS = 256;
  constexpr idx_t RECENT = 6;
  const auto fill = [](idx_t block) {
    return static_cast<uint8_t>(block % 251 + 1);
  };
  std::atomic<idx_t> created{0};
  ExternalFileCacheAppender appender(file);
  std::vector<data_t> bytes(BLOCK);
  const auto create = [&](idx_t block) {
    memset(bytes.data(), fill(block), BLOCK);
    appender.Append(bytes.data(), BLOCK);
    created.store(block + 1, std::memory_order_release);
  };
  for (idx_t block = 0; block < RECENT; block++) {
    create(block);
  }
  std::atomic<bool> done{false};
  std::atomic<idx_t> wrong{0};
  TaskExecutor executor(irs::Runtime::Get().Scheduler());
  for (idx_t task = 0; task < 3; task++) {
    executor.ScheduleTask(
      [&, task] {
        uint64_t seed = task * 7919 + 1;
        while (!done.load(std::memory_order_acquire)) {
          seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
          const auto block =
            created.load(std::memory_order_acquire) - 1 - (seed >> 33) % RECENT;
          auto pin = cache.Pin(*file, block);
          if (pin.Ptr()[0] != fill(block) ||
              pin.Ptr()[BLOCK - 1] != fill(block)) {
            wrong++;
          }
        }
      },
      "ExternalFileCacheTestTask");
  }
  for (idx_t block = RECENT; block < BLOCKS; block++) {
    create(block);
  }
  done.store(true, std::memory_order_release);
  executor.WorkOnTasks();
  ASSERT_EQ(wrong, 0);
  for (idx_t block = 0; block < BLOCKS; block++) {
    auto pin = cache.Pin(*file, block);
    ASSERT_EQ(pin.Ptr()[0], fill(block));
    ASSERT_EQ(pin.Ptr()[BLOCK - 1], fill(block));
  }
}

TEST_F(ExternalCacheSpillTest, TwoBufferManagersCanSpillToOneDirectory) {
  constexpr idx_t kFit = 8;
  const tests::MemoryLimit limit_memory{kFit * BLOCK};
  const auto directory = (test_dir() / "shared_spill").string();
  {
    StandardBufferManager first{directory};
    StandardBufferManager second{directory};
    std::vector<std::shared_ptr<BlockHandle>> blocks;
    for (auto* manager : {&first, &second}) {
      for (idx_t block = 0; block < 4 * kFit; ++block) {
        auto pin =
          manager->Allocate(MemoryTag::IN_MEMORY_TABLE,
                            BLOCK - Storage::DEFAULT_BLOCK_HEADER_SIZE, false);
        std::memset(pin.GetFileBuffer().InternalBuffer(),
                    static_cast<int>((manager == &first ? 1 : 101) + block),
                    BLOCK);
        blocks.push_back(pin.GetBlockHandle());
      }
      EXPECT_GT(manager->GetUsedSwap(), 0);
    }
    EXPECT_GE(CountFiles(directory, ".tmp"), 2);
    for (idx_t i = 0; i < blocks.size(); ++i) {
      auto& manager = i < 4 * kFit ? first : second;
      auto pin = manager.Pin(blocks[i]);
      const auto* data = pin.GetFileBuffer().InternalBuffer();
      const auto expected =
        static_cast<uint8_t>(i / (4 * kFit) * 100 + 1 + i % (4 * kFit));
      EXPECT_EQ(data[0], expected);
      EXPECT_EQ(data[BLOCK - 1], expected);
    }
  }
  EXPECT_EQ(CountFiles(directory, ".tmp"), 0);
}

}  // namespace
}  // namespace duckdb::cache_test
