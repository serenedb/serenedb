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

#include "iresearch/io/buffer/block_copy_store.hpp"
#include "iresearch/io/buffer/temporary_file_manager.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"

namespace duckdb::cache_test {
namespace {

class VersionedCacheSpillTest : public FileCacheTest {};

std::vector<std::string> NamedCopies(const std::string& directory) {
  LocalFileSystem local;
  const auto copies = local.JoinPath(directory, BlockCopyStore::DIRECTORY);
  std::vector<std::string> result;
  if (local.DirectoryExists(copies)) {
    local.ListFiles(copies, [&](const std::string& name, bool is_directory) {
      if (!is_directory) {
        result.push_back(local.JoinPath(copies, name));
      }
    });
  }
  return result;
}

constexpr idx_t COPY_SIZE = 8 + BLOCK;

template<typename ORDER>
void PinBlocks(ExternalFileCache& cache, InputFile& file, idx_t blocks,
               ORDER&& order) {
  for (idx_t i = 0; i < blocks; i++) {
    const auto block = order(i);
    ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(file, block), block)));
  }
}

struct CacheSession {
  explicit CacheSession(idx_t copy_limit = DConstants::INVALID_INDEX)
    : spill{copy_limit} {}
  BufferManager& Buffers() { return irs::Runtime::Get().Buffers(); }
  const tests::MemoryLimit limit_memory{8 * BLOCK};
  const SpillSize spill;
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  const ExternalFileCacheStatistics before = cache.GetStatistics();
};

TEST_F(VersionedCacheSpillTest, NewCacheReadsPersistentCopies) {
  const auto directory = irs::Runtime::Get().Buffers().GetTemporaryDirectory();
  TestFile file(test_dir() / "external_file_cache_named_copies.bin",
                32 * BLOCK);
  const auto forward = [](idx_t i) { return i; };
  const auto backward = [](idx_t i) { return 31 - i; };
  idx_t kept;
  {
    CacheSession first;
    auto cached = file.Open(first.cache, first.fs);
    PinBlocks(first.cache, *cached, 32, forward);
    ASSERT_EQ(first.fs.ReadCount(), 32);
    ASSERT_GT(first.cache.GetStatistics().spilled, first.before.spilled);
    ASSERT_EQ(CountFiles(directory, ".tmp"), 0);
  }

  kept = NamedCopies(directory).size();
  ASSERT_GE(kept, 16);
  ASSERT_LT(kept, 32);
  {
    CacheSession second;
    auto cached = file.Open(second.cache, second.fs);
    PinBlocks(second.cache, *cached, 32, backward);
    ASSERT_EQ(second.fs.ReadCount(), 32 - kept);
    ASSERT_GE(
      second.cache.GetStatistics().spill_reads - second.before.spill_reads,
      kept);
  }
  ASSERT_EQ(NamedCopies(directory).size(), 32);
  {
    CacheSession third;
    auto cached = file.Open(third.cache, third.fs);
    PinBlocks(third.cache, *cached, 32, forward);
    ASSERT_EQ(third.fs.ReadCount(), 0);
    ASSERT_EQ(third.Buffers().GetUsedSwap(), 32 * COPY_SIZE);

    cached.reset();
    third.cache.ForgetFile(file.path);
    ASSERT_TRUE((NamedCopies(directory).empty()));
    ASSERT_EQ(third.Buffers().GetUsedSwap(), 0);
  }
  {
    CacheSession fourth;
    auto cached = file.Open(fourth.cache, fourth.fs);
    PinBlocks(fourth.cache, *cached, 32, forward);
  }

  CacheSession fifth;
  auto cached = file.Open(fifth.cache, fifth.fs, "v2");
  PinBlocks(fifth.cache, *cached, 32, forward);
  ASSERT_EQ(fifth.fs.ReadCount(), 32);
}

TEST_F(VersionedCacheSpillTest, DamagedOrMissingCopiesAreRefetched) {
  const auto directory = irs::Runtime::Get().Buffers().GetTemporaryDirectory();
  TestFile file(test_dir() / "external_file_cache_damaged_copies.bin",
                32 * BLOCK);
  const auto forward = [](idx_t i) { return i; };
  {
    CacheSession first;
    auto cached = file.Open(first.cache, first.fs);
    PinBlocks(first.cache, *cached, 32, forward);
  }
  auto copies = NamedCopies(directory);
  ASSERT_GE(copies.size(), 16);
  const auto kept = copies.size();
  LocalFileSystem local;
  {
    auto truncated = local.OpenFile(copies[0], FileFlags::FILE_FLAGS_WRITE);
    truncated->Truncate(COPY_SIZE / 2);
    auto flipped = local.OpenFile(
      copies[1], FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE);
    data_t byte;
    flipped->Read(QueryContext(), &byte, 1, COPY_SIZE - 1);
    byte ^= 0xFF;
    flipped->Write(QueryContext(), &byte, 1, COPY_SIZE - 1);
  }
  {
    CacheSession second;
    auto cached = file.Open(second.cache, second.fs);
    PinBlocks(second.cache, *cached, 32, forward);
    ASSERT_EQ(second.fs.ReadCount(), 32 - kept + 2);
  }

  CacheSession third;
  auto cached = file.Open(third.cache, third.fs);
  ASSERT_TRUE((HoldsExpectedBytes(third.cache.Pin(*cached, 0), 0)));
  const auto reads = third.fs.ReadCount();
  for (auto& copy : NamedCopies(directory)) {
    local.RemoveFile(copy);
  }
  for (idx_t block = 1; block < 32; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(third.cache.Pin(*cached, block), block)));
  }
  ASSERT_EQ(third.fs.ReadCount(), reads + 31);
}

TEST_F(VersionedCacheSpillTest, OldestReleasedCopiesMakeRoom) {
  const auto directory = irs::Runtime::Get().Buffers().GetTemporaryDirectory();
  TestFile first_file(test_dir() / "external_file_cache_copy_room_first.bin",
                      32 * BLOCK);
  TestFile second_file(test_dir() / "external_file_cache_copy_room_second.bin",
                       32 * BLOCK);
  const auto forward = [](idx_t i) { return i; };
  {
    CacheSession first;
    auto cached = first_file.Open(first.cache, first.fs);
    PinBlocks(first.cache, *cached, 32, forward);
  }
  ASSERT_GT(NamedCopies(directory).size(), 16);
  {
    CacheSession second(16 * COPY_SIZE);
    auto cached = second_file.Open(second.cache, second.fs);
    ASSERT_TRUE((HoldsExpectedBytes(second.cache.Pin(*cached, 0), 0)));

    PinBlocks(second.cache, *cached, 32, forward);
    ASSERT_LE(second.Buffers().GetUsedSwap(), 16 * COPY_SIZE);
  }

  ASSERT_EQ(NamedCopies(directory).size(), 16);
  CacheSession third;
  auto first_cached = first_file.Open(third.cache, third.fs);
  PinBlocks(third.cache, *first_cached, 32, forward);
  ASSERT_EQ(third.fs.ReadCount(), 32);
  auto second_cached = second_file.Open(third.cache, third.fs);
  PinBlocks(third.cache, *second_cached, 32, forward);
  ASSERT_EQ(third.fs.ReadCount(), 32 + 16);
}

TEST_F(VersionedCacheSpillTest, RequiredSpillReclaimsSpaceFromRemoteCopies) {
  for (const std::string version : {"v1", ""}) {
    const auto directory =
      irs::Runtime::Get().Buffers().GetTemporaryDirectory();
    TestFile first_file(test_dir() / "external_file_cache_spill_room_first.bin",
                        16 * BLOCK);
    TestFile second_file(
      test_dir() / "external_file_cache_spill_room_second.bin", 16 * BLOCK);
    const auto forward = [](idx_t i) { return i; };
    CacheSession db;
    const auto previous = db.Buffers().GetMaxSwap();
    absl::Cleanup restore = [&] { db.Buffers().SetSwapLimit(previous); };
    db.Buffers().SetSwapLimit(24 * COPY_SIZE);
    auto first_cached = first_file.Open(db.cache, db.fs, version);
    PinBlocks(db.cache, *first_cached, 16, forward);
    auto second_cached = second_file.Open(db.cache, db.fs, version);
    PinBlocks(db.cache, *second_cached, 16, forward);
    const auto copies = NamedCopies(directory).size();
    ASSERT_GT(copies, 16);

    auto memory = db.cache.CreateUnbackedFile(
      "memory://external_file_cache_spill_room.bin");
    AppendBlocks(memory, 16, [](idx_t block) { return block + 1; });
    ASSERT_GT(db.cache.GetStatistics().spilled, db.before.spilled);
    ASSERT_LE(db.Buffers().GetUsedSwap(), 24 * COPY_SIZE);
    ASSERT_LT(NamedCopies(directory).size(), copies);
    for (idx_t block = 0; block < 16; block++) {
      auto pin = db.cache.Pin(*memory, block);
      ASSERT_EQ(pin.Ptr()[0], block + 1);
      ASSERT_EQ(pin.Ptr()[BLOCK - 1], block + 1);
    }
    const auto reads = db.fs.ReadCount();
    PinBlocks(db.cache, *first_cached, 16, forward);
    PinBlocks(db.cache, *second_cached, 16, forward);
    ASSERT_GT(db.fs.ReadCount(), reads);
    first_cached.reset();
    second_cached.reset();
    db.cache.ForgetFile(first_file.path);
    db.cache.ForgetFile(second_file.path);
  }
}

TEST_F(VersionedCacheSpillTest, UnversionedCopiesAreTemporary) {
  const auto directory = irs::Runtime::Get().Buffers().GetTemporaryDirectory();
  TestFile file(test_dir() / "external_file_cache_unnamed_copies.bin",
                32 * BLOCK);
  {
    CacheSession db;
    auto cached = file.Open(db.cache, db.fs, "");
    PinBlocks(db.cache, *cached, 32, [](idx_t i) { return i; });
    ASSERT_GT(db.cache.GetStatistics().spilled, db.before.spilled);
    ASSERT_FALSE((NamedCopies(directory).empty()));
    ASSERT_EQ(CountFiles(directory, ".tmp"), 0);
  }
  ASSERT_TRUE((NamedCopies(directory).empty()));
  ASSERT_EQ(CountFiles(directory, ".tmp"), 0);
}

TEST_F(VersionedCacheSpillTest, PublishedVersionNamesTheCopy) {
  TestFile written(test_dir() / "external_file_cache_written_copies.bin",
                   4 * BLOCK);
  TestFile other(test_dir() / "external_file_cache_written_copies_other.bin",
                 32 * BLOCK);
  {
    CacheSession db;
    PublishVersion(db.cache, written.path, 4 * BLOCK);
    auto pushing = other.Open(db.cache, db.fs);
    PinBlocks(db.cache, *pushing, 32, [](idx_t i) { return i; });
  }
  CacheSession db;
  auto cached = written.Open(db.cache, db.fs);
  PinBlocks(db.cache, *cached, 4, [](idx_t i) { return i; });
  ASSERT_EQ(db.fs.ReadCount(), 0);
}

TEST_F(VersionedCacheSpillTest, ReopenDropsRunCopiesStraysAndExcessFiles) {
  const auto directory = (test_dir() / "leftovers").string();
  LocalFileSystem local;
  local.CreateDirectory(directory);
  const auto copies = local.JoinPath(directory, BlockCopyStore::DIRECTORY);
  local.CreateDirectory(copies);
  const auto leftover = local.JoinPath(
    copies, BlockCopyName{BlockCopyName::OF_RUN | 1, 2}.ToString());
  auto write = [&](const std::string& path, idx_t size) {
    auto handle = local.OpenFile(
      path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
    std::vector<data_t> bytes(size, 1);
    handle->Write(QueryContext(), bytes.data(), bytes.size(), 0);
  };
  write(leftover, COPY_SIZE);
  const auto stray = local.JoinPath(copies, "stray");
  const auto empty = local.JoinPath(copies, BlockCopyName{1, 2}.ToString());
  write(stray, COPY_SIZE);
  write(empty, 0);
  for (idx_t i = 0; i < 32; ++i) {
    write(local.JoinPath(copies, BlockCopyName{2, i + 1}.ToString()),
          COPY_SIZE);
  }
  std::atomic<idx_t> used{0};
  TemporaryDirectoryHandle handle{directory, used, 32 * COPY_SIZE};
  auto& store = handle.GetCopies();
  store.Load(16 * COPY_SIZE);
  EXPECT_EQ(store.Bytes(), 16 * COPY_SIZE);
  EXPECT_EQ(NamedCopies(directory).size(), 16);
  EXPECT_FALSE(local.FileExists(leftover));
  EXPECT_FALSE(local.FileExists(stray));
  EXPECT_FALSE(local.FileExists(empty));
}

TEST_F(VersionedCacheSpillTest, DisablingSpillBypassesCopiesWhenReopening) {
  TestFile file(test_dir() / "disable_spill.bin", 32 * BLOCK);
  const auto forward = [](idx_t i) { return i; };
  {
    CacheSession session;
    auto cached = file.Open(session.cache, session.fs);
    PinBlocks(session.cache, *cached, 32, forward);
    ASSERT_GT(session.cache.GetStatistics().spilled, session.before.spilled);
  }
  const tests::ScopedSetting no_spill{"external_file_cache_spill",
                                      Value::BOOLEAN(false)};
  CacheSession session;
  auto cached = file.Open(session.cache, session.fs);
  PinBlocks(session.cache, *cached, 32, forward);
  EXPECT_EQ(session.fs.ReadCount(), 32);
  EXPECT_EQ(session.cache.GetStatistics().spilled, session.before.spilled);
}

}  // namespace
}  // namespace duckdb::cache_test
