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

class BlockCopyStoreTest : public TestBase {};

TEST_F(BlockCopyStoreTest, DiskSpaceOfCopiesServesAllThreads) {
  constexpr size_t kThreads = 4;
  constexpr size_t kBytes = size_t{1} << 12;
  constexpr size_t kSpace = 4 * kThreads * kBytes;
  auto db = tests::NewInstance();
  const auto directory = (test_dir() / "copies").string();
  duckdb::FileSystem::GetFileSystem(*db.instance).CreateDirectory(directory);
  std::atomic<duckdb::idx_t> used = 0;
  duckdb::TemporaryFileManager files{*db.instance, directory, used, "copies_"};
  duckdb::BlockCopyStore copies{*db.instance, directory, files, "copies_"};
  files.SetMaxSwapSpace(kSpace);
  files.SetCopies(&copies);
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread < kThreads; ++thread) {
    threads.emplace_back([&, thread] {
      duckdb::FileBuffer buffer{duckdb::BlockAllocator::Get(),
                                duckdb::FileBufferType::MANAGED_BUFFER, kBytes,
                                0};
      std::memset(buffer.InternalBuffer(), 0, buffer.AllocSize());
      for (size_t round = 0; round < 50000; ++round) {
        const duckdb::BlockCopyName name{thread + 1, round % 8};
        if (copies.TryWrite({}, name, buffer, kSpace)) {
          copies.Release(name);
        }
        ASSERT_NO_THROW(files.IncreaseSizeOnDisk(kBytes)) << "round " << round;
        files.DecreaseSizeOnDisk(kBytes);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
}

}  // namespace
