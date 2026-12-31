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

#include <absl/crc/crc32c.h>

#include <array>
#include <string_view>

#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/io/files/memory_file_system.hpp"
#include "iresearch/runtime/files.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"

namespace duckdb::cache_test {
namespace {

class RemoteFileCacheTest : public FileCacheTest {
 protected:
  void TearDown() override {
    auto& cache = irs::Runtime::Get().FileCache();
    cache.SetEnabled(true);
    cache.ForgetDirectory("remote://" + test_dir().string());
    FileCacheTest::TearDown();
  }
};

class RemoteTestFileSystem : public LocalFileSystem {
 public:
  static constexpr const char* PREFIX = "remote://";

  std::string GetName() const override { return "RemoteTestFileSystem"; }
  bool CanHandleFile(const std::string& path) override {
    return path.starts_with(PREFIX);
  }
  std::unique_ptr<FileHandle> OpenFile(
    const std::string& path, FileOpenFlags flags,
    optional_ptr<FileOpener> opener = nullptr) override {
    return LocalFileSystem::OpenFile(Local(path), flags, opener);
  }
  void MoveFile(const std::string& source, const std::string& target,
                optional_ptr<FileOpener> opener = nullptr) override {
    LocalFileSystem::MoveFile(Local(source), Local(target), opener);
  }
  void RemoveFile(const std::string& filename,
                  optional_ptr<FileOpener> opener = nullptr) override {
    LocalFileSystem::RemoveFile(Local(filename), opener);
  }
  bool TryRemoveFile(const std::string& filename,
                     optional_ptr<FileOpener> opener = nullptr) override {
    if (filename == failing_removal) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("cannot remove \"", filename, "\""));
    }
    return LocalFileSystem::TryRemoveFile(Local(filename), opener);
  }
  bool RemoveDirectoryExtended(
    const std::string& directory, const RemoveDirectoryOptions& options,
    optional_ptr<FileOpener> opener = nullptr) override {
    return LocalFileSystem::RemoveDirectoryExtended(Local(directory), options,
                                                    opener);
  }

  static constexpr const char* UPLOAD_TAG = "\"upload\"";
  std::string GetVersionTag(FileHandle& handle) override { return UPLOAD_TAG; }
  timestamp_t GetLastModifiedTime(FileHandle& handle) override {
    return Timestamp::FromEpochSeconds(1700000100);
  }

  void AbortFileWrite(FileHandle& handle) override {
    const auto path = handle.GetPath();
    handle.Close();
    LocalFileSystem::TryRemoveFile(path);
    aborted_writes++;
  }

  std::atomic<idx_t> versioned_opens{0};
  std::atomic<idx_t> aborted_writes{0};

  std::string failing_removal;

 protected:
  bool SupportsOpenFileExtended() const override { return true; }
  std::unique_ptr<FileHandle> OpenFileExtended(
    const OpenFileInfo& file, FileOpenFlags flags,
    optional_ptr<FileOpener> opener) override {
    if (file.extended_info && file.extended_info->etag) {
      versioned_opens++;
    }
    return OpenFile(file.path, flags, opener);
  }

 private:
  static std::string Local(const std::string& path) {
    return path.substr(strlen(PREFIX));
  }
};

void WriteThrough(FileWriter& writer, idx_t from, idx_t to) {
  for (idx_t written = from; written < to;) {
    const auto window = writer.Window();
    const auto count =
      std::min(window.size, std::min(to - written, 1000 + written % 7000));
    for (idx_t i = 0; i < count; i++) {
      window.data[i] = ExpectedByte(written + i);
    }
    writer.Commit(count, 0);
    written += count;
  }
}

bool HoldsUploadedBytes(const std::string& path, idx_t size) {
  LocalFileSystem local;
  auto handle = local.OpenFile(path, FileFlags::FILE_FLAGS_READ);
  if (NumericCast<idx_t>(handle->GetFileSize()) != size) {
    return false;
  }
  std::vector<uint8_t> data(size);
  handle->Read(data.data(), size, 0);
  for (idx_t i = 0; i < size; i++) {
    if (data[i] != ExpectedByte(i)) {
      return false;
    }
  }
  return true;
}
TEST_F(RemoteFileCacheTest, RemoteChangesInvalidateCachedFiles) {
  auto& fs = irs::Runtime::Get().Files();
  auto owned = std::make_unique<RemoteTestFileSystem>();
  auto& remote = *owned;
  fs.RegisterSubSystem(std::move(owned));
  absl::Cleanup unregister = [&] {
    fs.UnregisterSubSystem("RemoteTestFileSystem");
  };
  auto& cache = irs::Runtime::Get().FileCache();
  TestFile file(test_dir() / "database_fs_remote.bin", 2 * BLOCK + 10);
  const std::string path = RemoteTestFileSystem::PREFIX + file.path;
  ExternalFileCacheFileInfo info;

  auto fetched = fs.OpenBlockFile(path);
  ASSERT_EQ(fetched->GetSize(), 2 * BLOCK + 10);
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*fetched, 1), 1)));
  ASSERT_EQ(remote.versioned_opens, 0);

  PublishVersion(cache, path, 2 * BLOCK + 10);
  auto known = fs.OpenBlockFile(path);
  ASSERT_EQ(remote.versioned_opens, 1);
  ASSERT_TRUE((cache.IsCached(*known, 0, 2 * BLOCK + 10)));

  fs.OpenFile(path, FileFlags::FILE_FLAGS_READ)->Close();
  ASSERT_TRUE((cache.TryGetFile(path, info)));
  fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE)->Close();
  EXPECT_FALSE((cache.TryGetFile(path, info)));

  const std::string moved = path + ".moved";
  PublishVersion(cache, path, BLOCK);
  PublishVersion(cache, moved, BLOCK);
  fs.MoveFile(path, moved);
  EXPECT_FALSE((cache.TryGetFile(path, info)));
  EXPECT_FALSE((cache.TryGetFile(moved, info)));

  PublishVersion(cache, moved, BLOCK);
  ASSERT_TRUE((fs.TryRemoveFile(moved)));
  EXPECT_FALSE((cache.TryGetFile(moved, info)));
  PublishVersion(cache, moved, BLOCK);
  EXPECT_FALSE((fs.TryRemoveFile(moved)));
  ASSERT_TRUE((cache.TryGetFile(moved, info)));

  TestFile removed(test_dir() / "database_fs_removed.bin", BLOCK);
  TestFile batch(test_dir() / "database_fs_batch.bin", BLOCK);
  const std::string removed_path = RemoteTestFileSystem::PREFIX + removed.path;
  const std::string batch_path = RemoteTestFileSystem::PREFIX + batch.path;
  PublishVersion(cache, removed_path, BLOCK);
  PublishVersion(cache, batch_path, BLOCK);
  fs.RemoveFile(removed_path);
  fs.RemoveFiles(std::array{batch_path});
  EXPECT_FALSE((cache.TryGetFile(removed_path, info)));
  EXPECT_FALSE((cache.TryGetFile(batch_path, info)));

  TestFile before_failure(test_dir() / "database_fs_before_failure.bin", BLOCK);
  const std::string before_failure_path =
    RemoteTestFileSystem::PREFIX + before_failure.path;
  remote.failing_removal = before_failure_path + ".failing";
  PublishVersion(cache, before_failure_path, BLOCK);
  EXPECT_THROW(
    fs.RemoveFiles(std::array{before_failure_path, remote.failing_removal}),
    irs::IoError);
  EXPECT_FALSE((cache.TryGetFile(before_failure_path, info)));
  remote.failing_removal.clear();

  EXPECT_FALSE((fs.OpenBlockFile(file.path)));
  const std::string memory =
    std::string(MemoryFileSystem::PREFIX) + "database_fs.bin";
  absl::Cleanup remove = [&] { fs.TryRemoveFile(memory); };
  auto writer = fs.OpenFileWriter(memory);
  writer->Window().data[0] = 1;
  writer->Commit(1, 0);
  writer->Close();
  ASSERT_TRUE((fs.OpenBlockFile(memory)));
}

TEST_F(RemoteFileCacheTest, RemoteDirectoryRemovalInvalidatesSubtree) {
  auto& fs = irs::Runtime::Get().Files();
  fs.RegisterSubSystem(std::make_unique<RemoteTestFileSystem>());
  absl::Cleanup unregister = [&] {
    fs.UnregisterSubSystem("RemoteTestFileSystem");
  };
  auto& cache = irs::Runtime::Get().FileCache();
  LocalFileSystem local;
  const auto directory = (test_dir() / "database_fs_directory").string();
  local.CreateDirectory(directory);
  const auto inside = local.JoinPath(directory, "inside.bin");
  local
    .OpenFile(inside, FileFlags::FILE_FLAGS_WRITE |
                        FileFlags::FILE_FLAGS_FILE_CREATE_NEW)
    ->Close();
  const std::string remote_directory = RemoteTestFileSystem::PREFIX + directory;
  const std::string remote_inside = RemoteTestFileSystem::PREFIX + inside;
  const std::string remote_beside = remote_directory + "_beside.bin";
  PublishVersion(cache, remote_inside, BLOCK);
  PublishVersion(cache, remote_beside, BLOCK);

  fs.RemoveDirectory(remote_directory);
  EXPECT_FALSE((local.DirectoryExists(directory)));
  ExternalFileCacheFileInfo info;
  EXPECT_FALSE((cache.TryGetFile(remote_inside, info)));
  ASSERT_TRUE((cache.TryGetFile(remote_beside, info)));
}

TEST_F(RemoteFileCacheTest, UploadKeepsWriterBlocksInCache) {
  auto& fs = irs::Runtime::Get().Files();
  auto owned = std::make_unique<RemoteTestFileSystem>();
  auto& remote = *owned;
  fs.RegisterSubSystem(std::move(owned));
  absl::Cleanup unregister = [&] {
    fs.UnregisterSubSystem("RemoteTestFileSystem");
  };
  auto& cache = irs::Runtime::Get().FileCache();
  LocalFileSystem local;
  const auto local_path = (test_dir() / "database_fs_upload.bin").string();
  const std::string path = RemoteTestFileSystem::PREFIX + local_path;
  constexpr idx_t SIZE = 2 * BLOCK + 10;
  ExternalFileCacheFileInfo info;

  const auto idle = RuntimeFileSystem::GetPendingUploads();
  const auto pending_files = [&] {
    return RuntimeFileSystem::GetPendingUploads().files - idle.files;
  };
  const auto pending_bytes = [&] {
    return RuntimeFileSystem::GetPendingUploads().bytes - idle.bytes;
  };
  cache.SetEnabled(false);
  auto uncached = fs.OpenFileWriter(path);
  WriteThrough(*uncached, 0, SIZE);
  ASSERT_EQ(pending_files(), 1);
  ASSERT_EQ(pending_bytes(), SIZE);
  uncached->Close();
  ASSERT_EQ(pending_files(), 0);
  ASSERT_EQ(pending_bytes(), 0);
  ASSERT_TRUE((HoldsUploadedBytes(local_path, SIZE)));
  EXPECT_FALSE((cache.TryGetFile(path, info)));
  cache.SetEnabled(true);
  auto writer = fs.OpenFileWriter(path);
  ASSERT_TRUE((writer));
  WriteThrough(*writer, 0, SIZE);
  ASSERT_EQ(pending_files(), 1);
  ASSERT_EQ(pending_bytes(), SIZE);
  writer->Close();
  ASSERT_EQ(pending_files(), 0);
  ASSERT_EQ(pending_bytes(), 0);
  ASSERT_TRUE((HoldsUploadedBytes(local_path, SIZE)));
  ASSERT_TRUE((cache.TryGetFile(path, info)));
  ASSERT_EQ(info.validation.file_size, SIZE);
  ASSERT_EQ(info.validation.version_tag, RemoteTestFileSystem::UPLOAD_TAG);
  auto written = fs.OpenBlockFile(path);
  ASSERT_EQ(remote.versioned_opens, 1);
  ASSERT_TRUE((cache.IsCached(*written, 0, SIZE)));
  ASSERT_TRUE((HoldsExpectedBytes(cache.Pin(*written, 2), 2)));

  const std::string aborted = path + ".aborted";
  auto aborting = fs.OpenFileWriter(aborted);
  WriteThrough(*aborting, 0, BLOCK + 1);
  aborting->Abort();
  ASSERT_EQ(remote.aborted_writes, 1);
  ASSERT_EQ(pending_files(), 0);
  ASSERT_EQ(pending_bytes(), 0);
  EXPECT_FALSE((cache.TryGetFile(aborted, info)));
  EXPECT_FALSE((local.FileExists(local_path + ".aborted")));

  const std::string dropped = path + ".dropped";
  {
    auto dropping = fs.OpenFileWriter(dropped);
    WriteThrough(*dropping, 0, 10);
  }
  ASSERT_EQ(remote.aborted_writes, 2);
  ASSERT_EQ(pending_files(), 0);
  ASSERT_EQ(pending_bytes(), 0);
  EXPECT_FALSE((cache.TryGetFile(dropped, info)));

  std::vector<data_t> bytes(4 * BLOCK + 10);
  for (idx_t i = 0; i < bytes.size(); i++) {
    bytes[i] = ExpectedByte(i);
  }
  const auto crc = static_cast<uint32_t>(
    absl::ComputeCrc32c({const_char_ptr_cast(bytes.data()), bytes.size()}));
  for (const bool cached : {true, false}) {
    cache.SetEnabled(cached);
    BufferedFileWriter stream(fs, path, fs.OpenFileWriter(path));
    stream.WriteData(bytes.data(), 100);
    stream.WriteData(bytes.data() + 100, bytes.size() - 100);
    ASSERT_EQ(stream.Position(), bytes.size());
    ASSERT_EQ(stream.Checksum(), crc);
    ASSERT_EQ(pending_bytes(), bytes.size());
    stream.Close();
    ASSERT_TRUE((HoldsUploadedBytes(local_path, bytes.size())));
    ASSERT_EQ(cache.TryGetFile(path, info), cached);
  }
  cache.SetEnabled(true);
  {
    BufferedFileWriter unclosed(fs, dropped, fs.OpenFileWriter(dropped));
    unclosed.WriteData(bytes.data(), bytes.size());
  }
  ASSERT_EQ(remote.aborted_writes, 3);
  ASSERT_EQ(pending_files(), 0);
  EXPECT_FALSE((local.FileExists(local_path + ".dropped")));

  cache.SetEnabled(false);
  auto disabled = fs.OpenFileWriter(path);
  WriteThrough(*disabled, 0, BLOCK);
  disabled->Close();
  ASSERT_TRUE((HoldsUploadedBytes(local_path, BLOCK)));
  EXPECT_FALSE((cache.TryGetFile(path, info)));
}

#ifdef SDB_FAULT_INJECTION
TEST_F(RemoteFileCacheTest, UploadWhenCacheCannotAllocateBlock) {
  auto& fs = irs::Runtime::Get().Files();
  fs.RegisterSubSystem(std::make_unique<RemoteTestFileSystem>());
  absl::Cleanup unregister = [&] {
    fs.UnregisterSubSystem("RemoteTestFileSystem");
  };
  auto& cache = irs::Runtime::Get().FileCache();
  const auto local_path =
    (test_dir() / "database_fs_upload_uncached.bin").string();
  const std::string path = RemoteTestFileSystem::PREFIX + local_path;
  constexpr idx_t SIZE = 3 * BLOCK + 10;
  absl::Cleanup clear = [] { FaultPoints::Clear(); };

  auto writer = fs.OpenFileWriter(path);
  WriteThrough(*writer, 0, BLOCK + 5);
  ASSERT_TRUE((FaultPoints::Arm("remote_write_cache_block")));
  WriteThrough(*writer, BLOCK + 5, SIZE);
  writer->Close();
  ASSERT_TRUE((HoldsUploadedBytes(local_path, SIZE)));
  ExternalFileCacheFileInfo info;
  EXPECT_FALSE((cache.TryGetFile(path, info)));
}
#endif

TEST_F(RemoteFileCacheTest, SweepRetainsOpenAndCachedFiles) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile with_block(test_dir() / "external_file_cache_sweep_cached.bin",
                      2 * BLOCK);
  TestFile kept_open(test_dir() / "external_file_cache_sweep_open.bin",
                     2 * BLOCK);
  cache.Pin(*with_block.Open(cache, fs), 0);
  auto open = kept_open.Open(cache, fs);

  ExternalFileCacheFileInfo info;
  info.validation.file_size = 100;
  info.validation.version_tag = "v1";
  for (idx_t i = 0; i < 3000; i++) {
    cache.OpenFile("unused_" + std::to_string(i), info, true, nullptr);
  }
  ExternalFileCacheFileInfo found;
  EXPECT_FALSE((cache.TryGetFile("unused_0", found)));
  ASSERT_TRUE((cache.TryGetFile(with_block.path, found)));
  ASSERT_TRUE((cache.TryGetFile(kept_open.path, found)));
  ASSERT_EQ(cache.GetCachedFileInformation().size(), 1);
}

TEST_F(RemoteFileCacheTest, DisableDropsOnlyBackedBlocks) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_disable.bin", 4 * BLOCK);
  auto cached = file.Open(cache, fs);
  auto held = cache.Pin(*cached, 0);
  cache.Pin(*cached, 1);
  auto memory = cache.CreateUnbackedFile("memory://disable.bin");
  AppendBlocks(memory, 1, [](idx_t) { return 7; });

  cache.SetEnabled(false);
  EXPECT_FALSE((cache.IsEnabled()));
  ASSERT_TRUE((HoldsExpectedBytes(held, 0)));
  EXPECT_FALSE((cache.IsCached(*cached, 0, BLOCK)));
  EXPECT_FALSE((cache.IsCached(*cached, BLOCK, BLOCK)));
  ASSERT_EQ(cache.TryPinRange(*memory, 0, BLOCK)[0].Ptr()[BLOCK - 1], 7);
  held.Reset();
  ASSERT_EQ(cache.GetStatistics().used, BLOCK);
  cache.SetEnabled(true);
  ASSERT_TRUE((cache.IsEnabled()));
}

TEST_F(RemoteFileCacheTest, PinnedBlocksCannotBeEvicted) {
  const tests::MemoryLimit limit_memory{16 * BLOCK};

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_pinned.bin", 64 * BLOCK);
  auto cached = file.Open(cache, fs);

  std::vector<FilePin> pins;
  for (idx_t block = 0; block < 4; block++) {
    pins.push_back(cache.Pin(*cached, block));
  }
  for (idx_t block = 4; block < 64; block++) {
    auto pin = cache.Pin(*cached, block);
    ASSERT_TRUE((HoldsExpectedBytes(pin, block)));
  }
  for (idx_t block = 0; block < 4; block++) {
    ASSERT_TRUE((HoldsExpectedBytes(pins[block], block)));
    ASSERT_TRUE((cache.IsCached(*cached, block * BLOCK, BLOCK)));
  }
  ASSERT_LE(cache.GetStatistics().used, 16 * BLOCK);
}

TEST_F(RemoteFileCacheTest, PartialTailPins) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile partial(test_dir() / "external_file_cache_partial.bin",
                   BLOCK + 1000);

  auto cached = partial.Open(cache, fs);
  auto single = cache.Pin(*cached, 1);
  ASSERT_EQ(single.Size(), 1000);
  ASSERT_TRUE((HoldsExpectedBytes(single, 1)));
  single.Reset();
  cached.reset();
  cache.ForgetFile(partial.path);

  cached = partial.Open(cache, fs);
  auto pins = cache.PinRange(*cached, 0, BLOCK + 1000);
  ASSERT_EQ(pins.size(), 2);
  ASSERT_EQ(pins[1].Size(), 1000);
  ASSERT_TRUE((HoldsExpectedBytes(pins[1], 1)));
}

TEST_F(RemoteFileCacheTest, ReadFailureAllowsRetry) {
  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_failure.bin", 4 * BLOCK);
  auto cached = file.Open(cache, fs);

  fs.Fail(1);
  try {
    cache.Pin(*cached, 1);
    ADD_FAILURE() << "Expected injected read failure";
  } catch (const irs::IoError& error) {
    EXPECT_TRUE(error.Message().contains("injected read failure"));
  }
  auto pin = cache.Pin(*cached, 1);
  ASSERT_TRUE((HoldsExpectedBytes(pin, 1)));

  fs.Fail(1);
  cache.Prefetch(*cached, 2 * BLOCK, BLOCK);
  auto prefetched = cache.Pin(*cached, 2);
  ASSERT_TRUE((HoldsExpectedBytes(prefetched, 2)));
}

TEST_F(RemoteFileCacheTest, FailedPieceReleasesUnscheduledBlocks) {
  const NoWorkers no_workers;

  CountingSourceFileSystem fs;
  ExternalFileCache cache;
  TestFile file(test_dir() / "external_file_cache_cancelled_piece.bin",
                2 * PIECE_SIZE);
  auto cached = file.Open(cache, fs);

  fs.Fail(1);
  try {
    cache.PinRange(*cached, 0, 2 * PIECE_SIZE);
    ADD_FAILURE() << "Expected injected read failure";
  } catch (const irs::IoError& error) {
    EXPECT_TRUE(error.Message().contains("injected read failure"));
  }
  ASSERT_EQ(fs.TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{0, PIECE_SIZE}}));
  ASSERT_FALSE(cache.IsCached(*cached, PIECE_SIZE, BLOCK));
  auto pin = cache.Pin(*cached, PIECE_BLOCKS);
  ASSERT_TRUE((HoldsExpectedBytes(pin, PIECE_BLOCKS)));
}

}  // namespace
}  // namespace duckdb::cache_test
