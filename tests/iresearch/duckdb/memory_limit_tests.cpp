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
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <future>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/file_buffer.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/storage/block_allocator.hpp>
#include <iresearch/storage/block_copy_store.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/temporary_file_manager.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "test_resources.hpp"

namespace {

constexpr size_t kThreads = 4;
constexpr size_t kLarge = size_t{1} << 24;

struct MemoryLimitTest : ::testing::Test {
  template<typename Work>
  void OnThreads(const Work& work) {
    std::vector<std::thread> threads;
    for (size_t i = 0; i < kThreads; ++i) {
      threads.emplace_back([&, i] { work(i); });
    }
    for (auto& thread : threads) {
      thread.join();
    }
  }

  void AllowMore(size_t bytes) {
    manager.SetMemoryLimit(manager.GetUsedMemory() + bytes);
  }

  std::shared_ptr<duckdb::BlockHandle> WriteBlock(size_t bytes) {
    auto pin = manager.Allocate(duckdb::MemoryTag::EXTENSION, bytes, false);
    std::memset(pin.GetDataMutable(), 0, bytes);
    return pin.GetBlockHandle();
  }

  duckdb::DuckDB db = tests::NewInstance();
  duckdb::BufferManager& manager =
    duckdb::BufferManager::GetBufferManager(*db.instance);
  duckdb::Allocator& allocator = duckdb::BufferAllocator::Get(*db.instance);
  const std::string directory =
    absl::StrCat(::testing::TempDir(), "memory_limit_", ::getpid());
};

struct CachedObject final : duckdb::ObjectCacheEntry {
  static constexpr size_t kBytes = size_t{1} << 23;

  static std::string ObjectType() { return "cached-object"; }

  std::string GetObjectType() final { return ObjectType(); }

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return kBytes; }
};

TEST_F(MemoryLimitTest, MemoryOfACachedObjectServesAllThreads) {
  constexpr size_t kBytes = size_t{1} << 20;
  AllowMore(CachedObject::kBytes + kBytes);
  auto& cache = db.instance->GetObjectCache();
  OnThreads([&](size_t) {
    for (size_t round = 0; round < 5000; ++round) {
      cache.Put("object", std::make_shared<CachedObject>());
      ASSERT_NO_THROW(allocator.Allocate(kBytes)) << "round " << round;
    }
  });
}

TEST_F(MemoryLimitTest, AllocationsThatCannotFitFail) {
  AllowMore(kLarge + kLarge / 2);
  const auto pin = manager.Allocate(duckdb::MemoryTag::EXTENSION, kLarge);
  OnThreads([&](size_t) {
    for (size_t round = 0; round < 100; ++round) {
      EXPECT_THROW(allocator.Allocate(kLarge), duckdb::OutOfMemoryException);
    }
  });
}

#ifdef SDB_FAULT_INJECTION
TEST_F(MemoryLimitTest, AllocationWaitsForABlockBeingWritten) {
  constexpr std::string_view kWrite = "block_unload_before_temporary_write";
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  manager.SetTemporaryDirectory(directory);
  AllowMore(2 * kLarge + kLarge / 2);
  const auto written = WriteBlock(2 * kLarge);
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kWrite));
  auto writing =
    std::async(std::launch::async, [&] { return WriteBlock(kLarge); });
  while (!duckdb::FaultPoints::Disarm(absl::StrCat(kWrite, ":parked"))) {
    std::this_thread::yield();
  }
  auto waiting =
    std::async(std::launch::async, [&] { return WriteBlock(kLarge); });
  EXPECT_EQ(waiting.wait_for(std::chrono::milliseconds{200}),
            std::future_status::timeout);
  EXPECT_TRUE(duckdb::FaultPoints::Arm(absl::StrCat(kWrite, ":release")));
  EXPECT_NO_THROW(EXPECT_TRUE(writing.get()));
  EXPECT_NO_THROW(EXPECT_TRUE(waiting.get()));
}
#endif

TEST_F(MemoryLimitTest, DiskSpaceOfCopiesServesAllThreads) {
  constexpr size_t kBytes = size_t{1} << 12;
  auto& fs = duckdb::FileSystem::GetFileSystem(*db.instance);
  fs.CreateDirectory(directory);
  std::atomic<duckdb::idx_t> used = 0;
  duckdb::TemporaryFileManager files{*db.instance, directory, used, "copies_"};
  duckdb::BlockCopyStore copies{*db.instance, directory, files, "copies_"};
  files.SetMaxSwapSpace(4 * kThreads * kBytes);
  files.SetCopies(&copies);
  OnThreads([&](size_t thread) {
    duckdb::FileBuffer buffer{duckdb::BlockAllocator::Get(*db.instance),
                              duckdb::FileBufferType::MANAGED_BUFFER, kBytes,
                              0};
    std::memset(buffer.InternalBuffer(), 0, buffer.AllocSize());
    for (size_t round = 0; round < 50000; ++round) {
      const duckdb::BlockCopyName name{thread + 1, round % 8};
      if (copies.TryWrite({}, name, buffer, 4 * kThreads * kBytes)) {
        copies.Release(name);
      }
      ASSERT_NO_THROW(files.IncreaseSizeOnDisk(kBytes)) << "round " << round;
      files.DecreaseSizeOnDisk(kBytes);
    }
  });
  fs.RemoveDirectory(directory);
}

}  // namespace
