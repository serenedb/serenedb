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

#include <atomic>
#include <cstring>
#include <filesystem>
#include <iresearch/common/file_buffer.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/storage/block_allocator.hpp>
#include <iresearch/storage/block_copy_store.hpp>
#include <iresearch/storage/temporary_file_manager.hpp>
#include <string>
#include <thread>
#include <vector>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

constexpr size_t kBytes = size_t{1} << 12;

struct Copies {
  explicit Copies(const std::filesystem::path& root, size_t space)
    : directory{(root / "copies").string()} {
    duckdb::FileSystem::GetFileSystem(*db.instance).CreateDirectory(directory);
    files.SetMaxSwapSpace(space);
    files.SetCopies(&store);
  }

  bool Write(const duckdb::BlockCopyName& name, size_t limit) {
    duckdb::FileBuffer buffer{duckdb::BlockAllocator::Get(),
                              duckdb::FileBufferType::MANAGED_BUFFER, kBytes,
                              0};
    std::memset(buffer.InternalBuffer(), 0, buffer.AllocSize());
    if (!store.TryWrite({}, name, buffer, limit)) {
      return false;
    }
    store.Release(name);
    return true;
  }

  duckdb::DuckDB db = tests::NewInstance();
  std::string directory;
  std::atomic<duckdb::idx_t> used = 0;
  duckdb::TemporaryFileManager files{*db.instance, directory, used, "copies_"};
  duckdb::BlockCopyStore store{*db.instance, directory, files, "copies_"};
};

class BlockCopyStoreTest : public TestBase {};

TEST_F(BlockCopyStoreTest, DiskSpaceOfCopiesServesAllThreads) {
  constexpr size_t kThreads = 4;
  constexpr size_t kSpace = 4 * kThreads * kBytes;
  Copies copies{test_dir(), kSpace};
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread < kThreads; ++thread) {
    threads.emplace_back([&, thread] {
      for (size_t round = 0; round < 50000; ++round) {
        copies.Write({thread + 1, round % 8}, kSpace);
        ASSERT_NO_THROW(copies.files.IncreaseSizeOnDisk(kBytes))
          << "round " << round;
        copies.files.DecreaseSizeOnDisk(kBytes);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
}

TEST_F(BlockCopyStoreTest, CopiesGoOnlyWhereThatMakesEnoughRoom) {
  constexpr size_t kSpace = 8 * kBytes;
  Copies copies{test_dir(), kSpace};
  ASSERT_TRUE(copies.Write({1, 1}, kSpace));
  const size_t kept = copies.store.Bytes();
  ASSERT_GT(kept, 0);
  copies.files.IncreaseSizeOnDisk(5 * kBytes);

  EXPECT_EQ(copies.files.Room(), 3 * kBytes);
  EXPECT_THROW(copies.files.IncreaseSizeOnDisk(4 * kBytes),
               duckdb::OutOfMemoryException);
  EXPECT_EQ(copies.store.Bytes(), kept);

  copies.files.IncreaseSizeOnDisk(3 * kBytes);
  EXPECT_EQ(copies.store.Bytes(), 0);
  EXPECT_EQ(copies.files.Room(), 0);
}

}  // namespace
