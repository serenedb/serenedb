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
#include <fstream>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/io/buffer/block_copy_store.hpp"
#include "iresearch/io/buffer/file_buffer.hpp"
#include "iresearch/io/buffer/temporary_file_manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr size_t kBytes = size_t{1} << 12;

struct Copies {
  explicit Copies(const std::filesystem::path& root, size_t space)
    : directory{(root / "copies").string()} {
    irs::Runtime::Get().Files().CreateDirectory(directory);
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

  std::string directory;
  std::atomic<duckdb::idx_t> used = 0;
  duckdb::TemporaryFileManager files{directory, used, "copies_"};
  duckdb::BlockCopyStore store{directory, files, "copies_"};
};

class BlockCopyStoreTest : public TestBase {};

TEST_F(BlockCopyStoreTest, ParsesOnlyTheNamesItWrites) {
  const duckdb::BlockCopyName name{0x0123456789ABCDEF, 0x00000000FEDCBA98};
  const auto text = name.ToString();
  EXPECT_EQ(text, "0123456789abcdef00000000fedcba98");
  duckdb::BlockCopyName parsed;
  ASSERT_TRUE(duckdb::BlockCopyName::TryParse(text, parsed));
  EXPECT_EQ(parsed, name);
  for (const std::string_view other :
       {"", "0123456789abcdef00000000fedcba9",
        "0123456789abcdef00000000fedcba980", "0123456789ABCDEF00000000FEDCBA98",
        "0123456789abcdeF00000000fedcba98", "0123456789abcdeg00000000fedcba98",
        "00000000000000000000000000000000"}) {
    EXPECT_FALSE(duckdb::BlockCopyName::TryParse(other, parsed)) << other;
  }
  EXPECT_EQ(parsed, name);
}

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

TEST_F(BlockCopyStoreTest, LastReleaseMovesTheCopyToTheBack) {
  constexpr size_t kSpace = 64 * kBytes;
  Copies copies{test_dir(), kSpace};
  for (uint64_t id = 1; id <= 16; ++id) {
    ASSERT_TRUE(copies.Write({1, id}, kSpace));
  }
  const auto limit = copies.store.Bytes();
  ASSERT_TRUE(copies.store.Hold({1, 1}));
  ASSERT_TRUE(copies.store.Hold({1, 2}));
  ASSERT_TRUE(copies.store.Hold({1, 2}));
  ASSERT_TRUE(copies.store.Hold({1, 8}));
  ASSERT_TRUE(copies.store.Hold({1, 16}));
  copies.store.Release({1, 2});
  copies.store.Release({1, 1});
  ASSERT_TRUE(copies.Write({1, 17}, limit));
  EXPECT_FALSE(copies.store.Contains({1, 3}));
  EXPECT_TRUE(copies.store.Contains({1, 1}));
  EXPECT_TRUE(copies.store.Contains({1, 2}));
  copies.store.Remove({1, 17});
  copies.store.Remove({1, 4});
  copies.store.Release({1, 8});
  copies.store.Release({1, 16});
  copies.store.Release({1, 2});
  ASSERT_TRUE(copies.Write({1, 18}, copies.store.Bytes()));
  EXPECT_FALSE(copies.store.Contains({1, 5}));
  EXPECT_TRUE(copies.store.Contains({1, 16}));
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
               irs::ConfigurationLimitExceeded);
  EXPECT_EQ(copies.store.Bytes(), kept);

  copies.files.IncreaseSizeOnDisk(3 * kBytes);
  EXPECT_EQ(copies.store.Bytes(), 0);
  EXPECT_EQ(copies.files.Room(), 0);
}

TEST_F(BlockCopyStoreTest, DamagedCopiesAreNotRead) {
  constexpr size_t kPages = 4;
  constexpr size_t kSpace = 8 * kPages * kBytes;
  Copies copies{test_dir(), kSpace};
  duckdb::FileBuffer buffer{duckdb::BlockAllocator::Get(),
                            duckdb::FileBufferType::MANAGED_BUFFER,
                            kPages * kBytes, 0};
  const std::span bytes{reinterpret_cast<char*>(buffer.InternalBuffer()),
                        buffer.AllocSize()};
  for (size_t i = 0; i < bytes.size(); ++i) {
    bytes[i] = static_cast<char>(i * 7 + i / kBytes);
  }
  const duckdb::BlockCopyName name{1, 2};
  const duckdb::BlockCopyName other{1, 3};
  const auto path_of = [&](const duckdb::BlockCopyName& copy) {
    return std::filesystem::path{copies.directory} /
           duckdb::BlockCopyStore::DIRECTORY / copy.ToString();
  };
  const auto read = [&] {
    return copies.store.Read({}, name, duckdb::FileBufferType::MANAGED_BUFFER,
                             bytes.size(), nullptr);
  };
  const auto expect_damaged_by = [&](const auto& damage) {
    ASSERT_TRUE(copies.store.TryWrite({}, name, buffer, kSpace));
    const auto copy = read();
    ASSERT_TRUE(copy);
    ASSERT_EQ(0,
              std::memcmp(copy->InternalBuffer(), bytes.data(), bytes.size()));
    damage();
    EXPECT_FALSE(read());
    EXPECT_FALSE(copies.store.Contains(name));
  };
  const auto overwrite = [&](size_t offset, std::string_view with) {
    std::fstream file{path_of(name),
                      std::ios::in | std::ios::out | std::ios::binary};
    file.seekp(static_cast<std::streamoff>(offset));
    file.write(with.data(), static_cast<std::streamsize>(with.size()));
    ASSERT_TRUE(file);
  };

  ASSERT_TRUE(copies.store.TryWrite({}, other, buffer, kSpace));
  const auto header = std::filesystem::file_size(path_of(other)) - bytes.size();
  for (size_t offset = 0; offset <= header; ++offset) {
    SCOPED_TRACE(offset);
    expect_damaged_by([&] {
      char byte;
      std::ifstream{path_of(name), std::ios::binary}
        .seekg(static_cast<std::streamoff>(offset))
        .get(byte);
      byte ^= 8;
      overwrite(offset, {&byte, 1});
    });
  }
  expect_damaged_by([&] {
    overwrite(header, {bytes.data() + kBytes, kBytes});
    overwrite(header + kBytes, {bytes.data(), kBytes});
  });
  expect_damaged_by([&] {
    std::filesystem::copy_file(
      path_of(other), path_of(name),
      std::filesystem::copy_options::overwrite_existing);
  });
}

}  // namespace
