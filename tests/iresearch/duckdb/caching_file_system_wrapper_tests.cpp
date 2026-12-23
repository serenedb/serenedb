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
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <compare>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <future>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/opener_file_system.hpp>
#include <iresearch/formats/row_remote.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/external_file_cache/caching_file_system.hpp>
#include <iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/algo/wait_group.hpp>

#include "caching_test_utils.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::CachingFileSystem;
using duckdb::CachingFileSystemWrapper;
using duckdb::CachingMode;
using duckdb::FileFlags;
using duckdb::FileHandle;
using duckdb::FileMetadata;
using duckdb::FileOpenFlags;
using duckdb::FileSystem;
using duckdb::idx_t;
using duckdb::LocalFileSystem;
using duckdb::NotImplementedException;
using duckdb::OpenFileInfo;
using duckdb::QueryContext;
using tests::CacheLocalFileSystem;
using tests::CachingTestFile;

constexpr idx_t kBlock = duckdb::ExternalFileCache::DEFAULT_BLOCK_SIZE;
constexpr idx_t kBufferSize = 200;

class CachingFileSystemWrapperTest : public TestBase {};

class ObservedFileSystem : public CacheLocalFileSystem {
 public:
  using CacheLocalFileSystem::CacheLocalFileSystem;

  // Local preadv would bypass read tracking and fault injection.
  void ReadScattered(FileHandle& handle,
                     std::span<const duckdb::FileReadTarget> targets,
                     idx_t location) final {
    FileSystem::ReadScattered(handle, targets, location);
  }
};

struct ReadRange {
  idx_t location;
  idx_t size;
  auto operator<=>(const ReadRange&) const = default;
};

class TrackingFileSystem final : public ObservedFileSystem {
 public:
  using LocalFileSystem::Read;
  using ObservedFileSystem::ObservedFileSystem;

  std::string GetName() const final { return "TrackingFileSystem"; }

  void Read(FileHandle& handle, void* buffer, int64_t bytes,
            idx_t location) final {
    absl::MutexLock guard(_mutex);
    _reads.emplace_back(handle.GetPath(),
                        ReadRange{location, static_cast<idx_t>(bytes)});
    LocalFileSystem::Read(handle, buffer, bytes, location);
  }

  FileMetadata Stats(FileHandle& handle) final {
    auto info = LocalFileSystem::Stats(handle);
    info.version_tag =
      absl::StrCat(info.file_size, ":", info.last_modification_time.value);
    return info;
  }

  size_t ReadCount(std::string_view path, ReadRange range) const {
    absl::MutexLock guard(_mutex);
    return absl::c_count_if(_reads, [&](const auto& read) {
      return read.path == path && read.range == range;
    });
  }

  std::vector<ReadRange> TakeReads() {
    std::vector<ReadRange> result;
    {
      absl::MutexLock guard(_mutex);
      result.reserve(_reads.size());
      for (const auto& read : _reads) {
        result.push_back(read.range);
      }
      _reads.clear();
    }
    absl::c_sort(result);
    return result;
  }

 private:
  struct ReadCall {
    std::string path;
    ReadRange range;
  };

  mutable absl::Mutex _mutex;
  std::vector<ReadCall> _reads ABSL_GUARDED_BY(_mutex);
};

class FailingFileSystem final : public ObservedFileSystem {
 public:
  using LocalFileSystem::Read;
  using ObservedFileSystem::ObservedFileSystem;

  std::string GetName() const final { return "FailingFileSystem"; }

  void Read(FileHandle& handle, void* buffer, int64_t bytes,
            idx_t location) final {
    absl::MutexLock guard(_mutex);
    if (_fail) {
      // A failed local read must surface as the same I/O exception to waiters.
      throw duckdb::IOException("Injected read failure");
    }
    LocalFileSystem::Read(handle, buffer, bytes, location);
  }

  void FailReads(bool fail) {
    absl::MutexLock guard(_mutex);
    _fail = fail;
  }

 private:
  absl::Mutex _mutex;
  bool _fail ABSL_GUARDED_BY(_mutex) = false;
};

class CountingFileSystem final : public CacheLocalFileSystem {
 public:
  using CacheLocalFileSystem::CacheLocalFileSystem;

  std::string GetName() const final { return "CountingFileSystem"; }

  std::unique_ptr<FileHandle> OpenFile(
    const std::string& path, FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final {
    _opens.fetch_add(1, std::memory_order_relaxed);
    return LocalFileSystem::OpenFile(path, flags, opener);
  }

  size_t Opens() const { return _opens.load(std::memory_order_relaxed); }

 private:
  std::atomic<size_t> _opens{0};
};

class NoMetadataFileSystem final : public CacheLocalFileSystem {
 public:
  using CacheLocalFileSystem::CacheLocalFileSystem;

  std::string GetName() const final { return "NoMetadataFileSystem"; }

  FileMetadata Stats(FileHandle& handle) final {
    auto info = LocalFileSystem::Stats(handle);
    info.last_modification_time = FileMetadata{}.last_modification_time;
    info.version_tag.clear();
    return info;
  }
};

template<typename Source = TrackingFileSystem>
struct Cache {
  explicit Cache(const std::filesystem::path& directory) : source{directory} {}

  Source source;
  duckdb::DuckDB db = tests::NewCachingInstance();
  std::shared_ptr<CachingFileSystemWrapper> wrapper =
    std::make_shared<CachingFileSystemWrapper>(source, *db.instance,
                                               CachingMode::ALWAYS_CACHE);
};

TEST_F(CachingFileSystemWrapperTest, RejectsWrites) {
  Cache cache{test_dir()};
  const CachingTestFile file{test_dir() / "test_caching_write.txt",
                             "This is test content for write testing."};
  auto& wrapper = *cache.wrapper;
  auto handle =
    wrapper.OpenFile(file.WithoutValidation(), FileFlags::FILE_FLAGS_READ);
  char buffer[100] = "Attempted write data";
  EXPECT_THROW(wrapper.Write(*handle, buffer, std::strlen(buffer), 0),
               NotImplementedException);
  EXPECT_THROW(wrapper.Truncate(*handle, 0), NotImplementedException);
  EXPECT_THROW(wrapper.FileSync(*handle), NotImplementedException);
  EXPECT_THROW(wrapper.Trim(*handle, 0, 10), NotImplementedException);
  handle.reset();
  EXPECT_THROW(wrapper.OpenFile(file.Path(), FileFlags::FILE_FLAGS_WRITE),
               NotImplementedException);
  EXPECT_THROW(wrapper.OpenFile(file.Path(), FileFlags::FILE_FLAGS_READ |
                                               FileFlags::FILE_FLAGS_WRITE),
               NotImplementedException);
}

TEST_F(CachingFileSystemWrapperTest, ReusesReadsAcrossHandles) {
  Cache cache{test_dir()};
  constexpr std::string_view kContent =
    "This is test content for caching verification. It should only be read "
    "once.";
  const CachingTestFile file{test_dir() / "test_caching_file.txt", kContent};
  const auto info = file.WithoutValidation();
  for (size_t i = 0; i < 3; ++i) {
    auto handle = cache.wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
    char buffer[kBufferSize];
    handle->Read(QueryContext{}, buffer, kContent.size(), 0);
    EXPECT_EQ(std::string_view(buffer, kContent.size()), kContent) << i;
  }
  EXPECT_EQ(cache.source.ReadCount(file.Path(), {0, kContent.size()}), 1);

  constexpr std::string_view kSecond =
    "This is test content for chunked read testing. It has enough content.";
  const CachingTestFile second{test_dir() / "test_caching_file2.txt", kSecond};
  const auto second_info = second.WithoutValidation();
  for (const idx_t offset : {0, 20, 0}) {
    auto handle =
      cache.wrapper->OpenFile(second_info, FileFlags::FILE_FLAGS_READ);
    char buffer[kBufferSize];
    handle->Read(QueryContext{}, buffer, 20, offset);
    EXPECT_EQ(std::string_view(buffer, 20), kSecond.substr(offset, 20));
  }
  EXPECT_EQ(cache.source.ReadCount(second.Path(), {0, kSecond.size()}), 1);
}

TEST_F(CachingFileSystemWrapperTest, SequentialPositionedReads) {
  Cache cache{test_dir()};
  constexpr std::string_view kContent =
    "This is test content for sequential read testing.";
  const CachingTestFile file{test_dir() / "test_caching_sequential.txt",
                             kContent};
  auto handle =
    cache.wrapper->OpenFile(file.Path(), FileFlags::FILE_FLAGS_READ);
  char buffer[kBufferSize];
  handle->Read(QueryContext{}, buffer, 10, 0);
  handle->Read(QueryContext{}, buffer + 10, 10, 10);
  EXPECT_EQ(std::string_view(buffer, 20), kContent.substr(0, 20));
}

std::string Pattern(idx_t size, char first, idx_t step) {
  std::string content;
  content.resize_and_overwrite(size, [&](char* out, size_t) {
    for (idx_t i = 0; i < size; ++i) {
      out[i] = static_cast<char>(first + (i * step) % 26);
    }
    return size;
  });
  return content;
}

TEST_F(CachingFileSystemWrapperTest, SequentialReadAheadBatches) {
  Cache cache{test_dir()};
  constexpr idx_t kSize = 64 * kBlock + 50;
  const auto content = Pattern(kSize, 'A', 7);
  const CachingTestFile file{test_dir() / "test_caching_in_order.bin", content};
  const auto info = file.WithoutValidation();
  const auto scan = [&](FileHandle& handle) {
    auto bytes = std::make_unique_for_overwrite<char[]>(kSize);
    for (idx_t offset = 0; offset < kSize;) {
      const auto count = handle.Read(bytes.get() + offset, 32 * 1024);
      ASSERT_GT(count, 0);
      offset += static_cast<idx_t>(count);
    }
    ASSERT_EQ(std::string_view(bytes.get(), kSize), content);
  };

  auto first = cache.wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
  ASSERT_NO_FATAL_FAILURE(scan(*first));
  const std::vector<ReadRange> expected{
    {0, 8 * kBlock},
    {8 * kBlock, 16 * kBlock},
    {24 * kBlock, 32 * kBlock},
    {56 * kBlock, 8 * kBlock + 50},
  };
  EXPECT_EQ(cache.source.TakeReads(), expected);

  auto again = cache.wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
  ASSERT_NO_FATAL_FAILURE(scan(*again));
  EXPECT_TRUE(cache.source.TakeReads().empty());
}

TEST_F(CachingFileSystemWrapperTest, RemoteRowSourceReusesBatches) {
  Cache cache{test_dir()};
  constexpr idx_t kSize = 40 * kBlock + 7;
  const auto content = Pattern(kSize, 'a', 11);
  const CachingTestFile file{test_dir() / "test_remote_row_source_cached.bin",
                             content};
  const auto info = file.WithoutValidation();
  const auto scan = [&] {
    auto handle = cache.wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
    auto& db = *cache.db.instance;
    duckdb::RemoteRowSource source{*handle, kSize, duckdb::Allocator::Get(db),
                                   duckdb::TaskScheduler::GetScheduler(db)};
    ASSERT_TRUE(source.cached);
    auto cursor = source.Cursor();
    auto bytes = std::make_unique_for_overwrite<char[]>(kSize);
    for (idx_t offset = 0; offset < kSize;) {
      const auto step = std::min<idx_t>(100 * 1024, kSize - offset);
      ASSERT_EQ(cursor->Read(bytes.get() + offset, step, offset), step);
      offset += step;
    }
    EXPECT_EQ(std::string_view(bytes.get(), kSize), content);
    char middle[1000];
    constexpr idx_t kMiddle = 20 * kBlock - 500;
    ASSERT_EQ(cursor->Read(middle, sizeof(middle), kMiddle), sizeof(middle));
    EXPECT_EQ(std::string_view(middle, sizeof(middle)),
              std::string_view(content).substr(kMiddle, sizeof(middle)));
  };

  ASSERT_NO_FATAL_FAILURE(scan());
  const std::vector<ReadRange> expected{
    {0, 8 * kBlock},
    {8 * kBlock, 16 * kBlock},
    {24 * kBlock, 16 * kBlock + 7},
  };
  EXPECT_EQ(cache.source.TakeReads(), expected);
  ASSERT_NO_FATAL_FAILURE(scan());
  EXPECT_TRUE(cache.source.TakeReads().empty());
}

TEST_F(CachingFileSystemWrapperTest, OffsetReadsFetchOnlyMissingBlocks) {
  Cache cache{test_dir()};
  constexpr idx_t kStep = 32 * 1024;
  const CachingTestFile file{test_dir() / "test_caching_in_order_restart.bin",
                             std::string(64 * kBlock, 'x')};
  auto handle = cache.wrapper->OpenFile(file.WithoutValidation(),
                                        FileFlags::FILE_FLAGS_READ);
  char buffer[kStep];
  constexpr idx_t kOffsets[]{
    0, kStep, kBlock, 32 * kBlock, 32 * kBlock + kStep, 33 * kBlock};
  for (const auto offset : kOffsets) {
    handle->Read(QueryContext{}, buffer, kStep, offset);
  }
  EXPECT_EQ(std::string_view(buffer, kStep), std::string(kStep, 'x'));
  const std::vector<ReadRange> expected{
    {0, kBlock},
    {kBlock, kBlock},
    {32 * kBlock, kBlock},
    {33 * kBlock, kBlock},
  };
  EXPECT_EQ(cache.source.TakeReads(), expected);
}

TEST_F(CachingFileSystemWrapperTest, SeekAndReset) {
  Cache cache{test_dir()};
  const CachingTestFile file{test_dir() / "test_caching_seek.txt",
                             "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"};
  auto& wrapper = *cache.wrapper;
  auto handle =
    wrapper.OpenFile(file.WithoutValidation(), FileFlags::FILE_FLAGS_READ);
  char buffer[100];
  const auto read = [&](idx_t position, std::string_view expected) {
    handle->Read(QueryContext{}, buffer, expected.size(), position);
    EXPECT_EQ(std::string_view(buffer, expected.size()), expected) << position;
  };
  const auto seek_and_read = [&](idx_t position, std::string_view expected) {
    wrapper.Seek(*handle, position);
    EXPECT_EQ(wrapper.SeekPosition(*handle), position);
    read(position, expected);
  };
  read(0, "01234");
  seek_and_read(10, "ABCDE");
  seek_and_read(5, "56789");
  wrapper.Reset(*handle);
  EXPECT_EQ(wrapper.SeekPosition(*handle), 0);
  read(0, "01234");
  seek_and_read(0, "012");
  seek_and_read(5, "5678");
  seek_and_read(10, "ABCDE");
  seek_and_read(15, "FGHI");
  seek_and_read(20, "KLM");
  seek_and_read(25, "PQRS");
  seek_and_read(30, "UVWXYZ");
  seek_and_read(12, "CDE");
}

TEST_F(CachingFileSystemWrapperTest, ListAndSyncFiles) {
  Cache cache{test_dir()};
  const auto directory = (test_dir() / "test_list_dir").string();
  LocalFileSystem local;
  local.CreateDirectory(directory);
  absl::Cleanup remove = [&] { local.RemoveDirectory(directory); };
  const std::vector<std::string> expected{
    "file1.txt",
    "file2.txt",
    "file3.txt",
    "file4.txt",
  };
  std::array<std::optional<CachingTestFile>, 4> files;
  for (size_t i = 0; i < files.size(); ++i) {
    files[i].emplace(FileSystem::JoinPath(directory, expected[i]),
                     absl::StrCat("Test content for ", expected[i]));
  }

  std::vector<std::string> actual;
  actual.reserve(expected.size());
  cache.wrapper->ListFiles(directory,
                           [&](const std::string& path, bool is_dir) {
                             if (!is_dir) {
                               actual.emplace_back(path);
                             }
                           });
  absl::c_sort(actual);
  ASSERT_EQ(actual.size(), expected.size());
  EXPECT_EQ(actual, expected);

  std::vector<std::string> listed;
  listed.reserve(expected.size());
  FileSystem& wrapper = *cache.wrapper;
  ASSERT_TRUE(wrapper.ListFiles(
    directory, [&](OpenFileInfo& info) { listed.push_back(info.path); },
    nullptr, {.strict = true}));
  absl::c_sort(listed);
  EXPECT_EQ(listed, expected);
  wrapper.SyncFiles({files.front()->Path()});
  wrapper.SyncDirectory(directory);
}

template<size_t Count>
void CheckReaders(const auto& read) {
  // Start one thread per reader together and report worker failures to gtest
  // on the calling thread.
  yaclib::WaitGroup<> start{1};
  std::array<std::future<bool>, Count> results;
  {
    absl::Cleanup release = [&] { start.Done(); };
    for (size_t i = 0; i < Count; ++i) {
      results[i] = std::async(std::launch::async, [&, i] {
        start.Wait();
        return read(i);
      });
    }
  }
  for (size_t i = 0; i < Count; ++i) {
    EXPECT_TRUE(results[i].get()) << i;
  }
}

TEST_F(CachingFileSystemWrapperTest, ParallelReadsShareOneHandle) {
  Cache cache{test_dir()};
  constexpr std::string_view kContent =
    "Test content for parallel read access. This is a longer string to allow "
    "multiple reads. Adding more content so that eight threads can each read "
    "twenty bytes without going past the end of the file.";
  const CachingTestFile file{test_dir() / "test_caching_parallel.txt",
                             kContent};
  auto handle = cache.wrapper->OpenFile(
    file.WithoutValidation(),
    FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
  CheckReaders<8>([&](size_t i) {
    constexpr idx_t kChunk = 20;
    const auto offset = i * kChunk;
    char buffer[kBufferSize];
    handle->Read(QueryContext{}, buffer, kChunk, offset);
    return std::string_view(buffer, kChunk) == kContent.substr(offset, kChunk);
  });
}

duckdb::OpenerFileSystem& RegisterTrackingFileSystem(
  duckdb::DatabaseInstance& db, const std::filesystem::path& directory) {
  auto& opener = db.GetFileSystem().Cast<duckdb::OpenerFileSystem>();
  opener.GetFileSystem().RegisterSubSystem(
    std::make_unique<TrackingFileSystem>(directory));
  return opener;
}

TEST_F(CachingFileSystemWrapperTest, OpenerHonorsCacheModes) {
  constexpr std::string_view kContent = "File used for caching enabled testing";
  // Catch sections each had a fresh cache. An enabled read must not populate
  // the database used to test disabled caching.
  for (const auto mode : {CachingMode::ALWAYS_CACHE, CachingMode::NO_CACHING}) {
    SCOPED_TRACE(mode == CachingMode::ALWAYS_CACHE ? "enabled" : "disabled");
    const CachingTestFile file{test_dir() / "test_caching_parallel.txt",
                               kContent};
    auto db = tests::NewCachingInstance();
    auto& opener = RegisterTrackingFileSystem(*db.instance, test_dir());
    FileOpenFlags flags{FileFlags::FILE_FLAGS_READ};
    flags.SetCachingMode(mode);
    {
      auto handle = opener.OpenFile(file.Path(), flags);
      char buffer[kBufferSize];
      handle->Read(QueryContext{}, buffer, kContent.size(), 0);
      EXPECT_EQ(std::string_view(buffer, kContent.size()), kContent);
      EXPECT_TRUE(handle->CanSeek());
    }
    const auto cached =
      db.instance->GetExternalFileCache().GetCachedFileInformation();
    EXPECT_EQ(cached.empty(), mode == CachingMode::NO_CACHING);
  }
}

TEST_F(CachingFileSystemWrapperTest, OversizedRangeReturnsAvailableBytes) {
  constexpr std::string_view kContent = "File used for over-sized read testing";
  const CachingTestFile file{test_dir() / "test_oversized_read.txt", kContent};
  auto db = tests::NewCachingInstance();
  auto& opener = RegisterTrackingFileSystem(*db.instance, test_dir());
  FileOpenFlags flags{FileFlags::FILE_FLAGS_READ};
  flags.SetCachingMode(CachingMode::ALWAYS_CACHE);
  auto handle = opener.OpenFile(file.Path(), flags);
  char buffer[kBufferSize];
  const auto count = handle->Read(QueryContext{}, buffer, kContent.size() + 1);
  ASSERT_EQ(count, kContent.size());
  EXPECT_EQ(std::string_view(buffer, kContent.size()), kContent);
}

TEST_F(CachingFileSystemWrapperTest, ConcurrentHandlesFetchTheSameBlockOnce) {
  Cache cache{test_dir()};
  constexpr std::string_view kContent =
    "Test content for concurrent same-block access. All threads read the "
    "same region of this file.";
  const CachingTestFile file{test_dir() / "test_caching_concurrent_block.txt",
                             kContent};
  const auto info = file.WithoutValidation();
  CheckReaders<8>([&](size_t) {
    auto handle = cache.wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
    char buffer[kBufferSize];
    handle->Read(QueryContext{}, buffer, kContent.size(), 0);
    return std::string_view(buffer, kContent.size()) == kContent;
  });
  EXPECT_EQ(cache.source.ReadCount(file.Path(), {0, kContent.size()}), 1);
}

TEST_F(CachingFileSystemWrapperTest, ReadFailureReachesEveryWaiter) {
  Cache<FailingFileSystem> cache{test_dir()};
  constexpr std::string_view kContent =
    "Test content for IO error propagation testing across multiple threads.";
  const CachingTestFile file{test_dir() / "test_caching_io_error.txt",
                             kContent};
  const auto info = file.WithoutValidation();
  cache.source.FailReads(true);
  CheckReaders<4>([&](size_t) {
    auto handle = cache.wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
    char buffer[kBufferSize];
    try {
      handle->Read(QueryContext{}, buffer, kContent.size(), 0);
    } catch (const duckdb::IOException&) {
      return true;
    }
    return false;
  });
}

TEST_F(CachingFileSystemWrapperTest, RecoversAfterTransientReadFailure) {
  Cache<FailingFileSystem> cache{test_dir()};
  constexpr std::string_view kContent =
    "Transient error recovery test content for caching file system.";
  const CachingTestFile file{test_dir() / "test_caching_transient.txt",
                             kContent};
  const auto info = file.WithoutValidation();
  cache.source.FailReads(true);
  {
    auto handle = cache.wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
    char buffer[kBufferSize];
    EXPECT_THROW(handle->Read(QueryContext{}, buffer, kContent.size(), 0),
                 duckdb::IOException);
  }

  cache.source.FailReads(false);
  auto handle = cache.wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
  char buffer[kBufferSize];
  ASSERT_NO_THROW(handle->Read(QueryContext{}, buffer, kContent.size(), 0));
  EXPECT_EQ(std::string_view(buffer, kContent.size()), kContent);
}

TEST_F(CachingFileSystemWrapperTest, ZeroByteReads) {
  Cache cache{test_dir()};
  const CachingTestFile file{test_dir() / "test_caching_zero_read.txt",
                             "Some content for zero-byte read testing."};
  auto handle = cache.wrapper->OpenFile(file.WithoutValidation(),
                                        FileFlags::FILE_FLAGS_READ);
  char buffer[kBufferSize];
  EXPECT_NO_THROW(handle->Read(QueryContext{}, buffer, 0, 0));
  EXPECT_NO_THROW(handle->Read(QueryContext{}, buffer, 0, 10));
}

TEST_F(CachingFileSystemWrapperTest, NegativeInfiniteLastModified) {
  Cache<NoMetadataFileSystem> cache{test_dir()};
  constexpr std::string_view kContent =
    "Test content for ninfinity last_modified overflow reproducer.";
  const CachingTestFile file{test_dir() / "test_ninfinity_last_modified.txt",
                             kContent};
  auto handle =
    cache.wrapper->OpenFile(file.Path(), FileFlags::FILE_FLAGS_READ);
  char buffer[kBufferSize];
  ASSERT_NO_THROW(handle->Read(QueryContext{}, buffer, kContent.size(), 0));
  EXPECT_EQ(std::string_view(buffer, kContent.size()), kContent);
}

void CheckCopy(const duckdb::FileBufferHandleGroup& group,
               std::string_view expected) {
  auto bytes =
    std::make_unique_for_overwrite<duckdb::data_t[]>(expected.size());
  group.CopyTo(bytes.get(), expected.size());
  EXPECT_EQ(std::memcmp(bytes.get(), expected.data(), expected.size()), 0);
}

TEST_F(CachingFileSystemWrapperTest, BufferGroupsCoverEachRequestedRange) {
  TrackingFileSystem source{test_dir()};
  auto db = tests::NewCachingInstance();
  constexpr idx_t kExtra = 100;
  constexpr idx_t kSize = kBlock + kExtra;
  const auto content = Pattern(kSize, 'A', 1);
  const CachingTestFile file{test_dir() / "test_multi_block.bin", content};
  CachingFileSystem fs{source, *db.instance};
  auto handle =
    fs.OpenFile(file.WithoutValidation(), FileFlags::FILE_FLAGS_READ);

  const auto check = [&](idx_t offset, idx_t size,
                         std::span<const idx_t> pin_sizes) {
    SCOPED_TRACE(offset);
    const auto group = handle->Read(size, offset);
    const auto& pins = group.GetHandles();
    ASSERT_EQ(pins.size(), pin_sizes.size());
    idx_t position = offset;
    for (size_t i = 0; i < pins.size(); ++i) {
      ASSERT_EQ(pins[i].Size(), pin_sizes[i]) << i;
      EXPECT_EQ(
        std::memcmp(pins[i].Ptr(), content.data() + position, pin_sizes[i]), 0)
        << i;
      position += pin_sizes[i];
    }
    ASSERT_EQ(position, offset + size);
    CheckCopy(group, std::string_view(content).substr(offset, size));
  };

  check(0, kSize, std::array<idx_t, 2>{kBlock, kExtra});
  auto cached = db.instance->GetExternalFileCache().GetCachedFileInformation();
  ASSERT_EQ(cached.size(), 2);
  absl::c_sort(cached, [](const auto& a, const auto& b) {
    return a.location < b.location;
  });
  EXPECT_EQ(cached[0].location, 0);
  EXPECT_EQ(cached[0].nr_bytes, kBlock);
  EXPECT_TRUE(cached[0].loaded);
  EXPECT_EQ(cached[1].location, kBlock);
  EXPECT_EQ(cached[1].nr_bytes, kExtra);
  EXPECT_TRUE(cached[1].loaded);

  check(kBlock - 200, 250, std::array<idx_t, 2>{200, 50});
  check(kBlock + 10, 50, std::array<idx_t, 1>{50});
  check(0, 100, std::array<idx_t, 1>{100});
}

TEST_F(CachingFileSystemWrapperTest, BufferGroupsStopAtEndOfFile) {
  Cache cache{test_dir()};
  constexpr std::string_view kContent =
    "Hello, this is test content for EOF behavior.";
  const CachingTestFile file{test_dir() / "test_eof_behavior.bin", kContent};
  const auto info = file.WithoutValidation();
  FileOpenFlags flags{FileFlags::FILE_FLAGS_READ};
  flags.SetCachingMode(CachingMode::ALWAYS_CACHE);
  {
    CachingFileSystem fs{cache.source, *cache.db.instance};
    auto handle = fs.OpenFile(info, flags);
    const auto group = handle->Read(100, kContent.size() - 10);
    const auto& pins = group.GetHandles();
    ASSERT_EQ(pins.size(), 1);
    EXPECT_EQ(pins.front().Size(), 10);
    CheckCopy(group, kContent.substr(kContent.size() - 10));
  }
  {
    // Sequential reads moved to the wrapper, which returns the byte count
    // instead of updating the requested size in place.
    auto handle = cache.wrapper->OpenFile(info, flags);
    char buffer[kContent.size() + 100];
    ASSERT_EQ(handle->SeekPosition(), 0);
    ASSERT_EQ(handle->Read(buffer, sizeof(buffer)), kContent.size());
    EXPECT_EQ(std::string_view(buffer, kContent.size()), kContent);
    EXPECT_EQ(handle->SeekPosition(), kContent.size());
    EXPECT_EQ(handle->Read(buffer, sizeof(buffer)), 0);
    EXPECT_EQ(handle->SeekPosition(), kContent.size());
  }
}

TEST_F(CachingFileSystemWrapperTest, FullyCachedReadAvoidsReopening) {
  CountingFileSystem source{test_dir()};
  auto db = tests::NewCachingInstance();
  const std::string content(kBlock, 'X');
  const CachingTestFile file{test_dir() / "test_skip_open.bin", content};
  CachingFileSystem fs{source, *db.instance};
  const auto read = [&] {
    auto handle =
      fs.OpenFile(file.WithoutValidation(), FileFlags::FILE_FLAGS_READ);
    const auto group = handle->Read(kBlock, 0);
    CheckCopy(group, content);
  };
  read();
  EXPECT_GE(source.Opens(), 1);
  read();
  EXPECT_EQ(source.Opens(), 1);
}

TEST_F(CachingFileSystemWrapperTest, HandleOutlivesItsFileSystem) {
  const CachingTestFile file{test_dir() / "handle_outlives_file_system.txt",
                             "payload"};
  LocalFileSystem local;
  auto opened_in = tests::NewInstance();
  auto other = tests::NewInstance();
  std::optional<CachingFileSystem> fs;
  fs.emplace(local, *opened_in.instance);
  auto handle = fs->OpenFile(file.Path(), FileFlags::FILE_FLAGS_READ);
  fs.reset();
  fs.emplace(local, *other.instance);

  auto& opened_in_buffers =
    duckdb::BufferManager::GetBufferManager(*opened_in.instance);
  auto& other_buffers =
    duckdb::BufferManager::GetBufferManager(*other.instance);
  const auto used_by_opened_in = opened_in_buffers.GetUsedMemory();
  const auto used_by_other = other_buffers.GetUsedMemory();
  const auto group = handle->Read(7, 0);
  CheckCopy(group, "payload");
  EXPECT_GT(opened_in_buffers.GetUsedMemory(), used_by_opened_in);
  EXPECT_EQ(other_buffers.GetUsedMemory(), used_by_other);
}

}  // namespace
