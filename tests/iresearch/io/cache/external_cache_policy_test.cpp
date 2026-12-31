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

#include <array>

#include "iresearch/io/cache/cached_file.hpp"
#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/io/cache/validation.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"
#include "tests/iresearch/io/cache/unchanged_validators.hpp"

namespace duckdb::cache_test {
namespace {

class ExternalCachePolicyTest : public TestBase {
 protected:
  ExternalFileCache& cache = irs::Runtime::Get().FileCache();
  const tests::ScopedSetting cache_local{"cache_local_files",
                                         Value::BOOLEAN(true)};
  void TearDown() override {
    cache.SetEnabled(true);
    cache.ForgetDirectory(test_dir().string());
    TestBase::TearDown();
  }
};

class SimpleTrackingFileSystem : public LocalFileSystem {
 public:
  FileMetadata Stats(FileHandle& handle) override {
    auto info = LocalFileSystem::Stats(handle);
    info.version_tag =
      absl::StrCat(info.file_size, ":", info.last_modification_time.value);
    return info;
  }
};

class NoMetadataFileSystem : public LocalFileSystem {
 public:
  FileMetadata Stats(FileHandle& handle) override {
    auto info = LocalFileSystem::Stats(handle);
    info.last_modification_time = timestamp_t(0);
    info.version_tag.clear();
    return info;
  }
};

class FreshnessOnlyFileSystem final : public NoMetadataFileSystem {
 public:
  int64_t max_age_micros = 600 * 1000000LL;
  FileMetadata Stats(FileHandle& handle) final {
    auto info = NoMetadataFileSystem::Stats(handle);
    info.cache_valid_until =
      timestamp_t(Timestamp::GetCurrentTimestamp().value + max_age_micros);
    return info;
  }
};
class CachePolicyFileSystem : public SimpleTrackingFileSystem {
 public:
  FileMetadata Stats(FileHandle& handle) override {
    stats_count++;
    auto metadata = SimpleTrackingFileSystem::Stats(handle);
    metadata.version_tag = version_tag;
    metadata.cache_valid_until = cache_valid_until;
    return metadata;
  }

  std::optional<timestamp_t> GetCacheValidUntil(FileHandle& handle) override {
    return cache_valid_until;
  }

  std::string version_tag = "v1";
  timestamp_t cache_valid_until = timestamp_t::infinity();
  idx_t stats_count = 0;
};

class BlockingCachePolicyFileSystem : public CachePolicyFileSystem {
 public:
  void Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
            idx_t location) override {
    {
      absl::MutexLock guard(lock);
      read_count++;
      auto released = [&]()
                        ABSL_NO_THREAD_SAFETY_ANALYSIS { return !block_reads; };
      lock.Await(absl::Condition(&released));
    }
    CachePolicyFileSystem::Read(handle, buffer, nr_bytes, location);
  }
  void ReadScattered(FileHandle& handle,
                     std::span<const FileReadTarget> targets,
                     idx_t location) override {
    FileSystem::ReadScattered(handle, targets, location);
  }

  void BlockReads() {
    absl::MutexLock guard(lock);
    block_reads = true;
  }

  void WaitForReadCount(idx_t count) {
    absl::MutexLock guard(lock);
    auto reached = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
      return read_count >= count;
    };
    lock.Await(absl::Condition(&reached));
  }

  void ReleaseReads() {
    absl::MutexLock guard(lock);
    block_reads = false;
  }

  idx_t GetReadCount() {
    absl::MutexLock guard(lock);
    return read_count;
  }

 private:
  absl::Mutex lock;
  bool block_reads ABSL_GUARDED_BY(lock) = false;
  idx_t read_count ABSL_GUARDED_BY(lock) = 0;
};

class ReadRecordingFileSystem : public SimpleTrackingFileSystem {
 public:
  void Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
            idx_t location) override {
    {
      absl::MutexLock guard(lock);
      reads.emplace_back(location, NumericCast<idx_t>(nr_bytes));
    }
    SimpleTrackingFileSystem::Read(handle, buffer, nr_bytes, location);
  }
  void ReadScattered(FileHandle& handle,
                     std::span<const FileReadTarget> targets,
                     idx_t location) override {
    FileSystem::ReadScattered(handle, targets, location);
  }

  std::vector<std::pair<idx_t, idx_t>> TakeReads() {
    absl::MutexLock guard(lock);
    auto result = std::move(reads);
    reads.clear();
    std::sort(result.begin(), result.end());
    return result;
  }

 private:
  absl::Mutex lock;
  std::vector<std::pair<idx_t, idx_t>> reads ABSL_GUARDED_BY(lock);
};

constexpr int64_t SHORT_MAX_AGE_MICROS = 100 * 1000LL;

OpenFileInfo MakeTestOpenFileInfo(const std::string& path) {
  OpenFileInfo info(path);
  info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  info.extended_info->options["validate_external_file_cache"] =
    Value::BOOLEAN(false);
  return info;
}

OpenFileInfo MakeValidatingOpenFileInfo(const std::string& path) {
  OpenFileInfo info(path);
  info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  info.extended_info->options["validate_external_file_cache"] =
    Value::BOOLEAN(true);
  return info;
}

std::string MakeTestContent(idx_t size) {
  std::string content(size, '\0');
  for (idx_t i = 0; i < size; i++) {
    content[i] = static_cast<char>('A' + (i % 26));
  }
  return content;
}

std::string ReadFull(CachingFileHandle& handle, idx_t size, idx_t offset = 0) {
  auto group = handle.Read(size, offset);
  std::string result(size, '\0');
  group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), size);
  return result;
}

std::string ReadSequential(FileHandle& handle, idx_t size) {
  std::string result(size, '\0');
  result.resize(NumericCast<idx_t>(handle.Read(result.data(), size)));
  return result;
}
void WriteTestContent(const std::string& path, const std::string& content) {
  auto local_fs = FileSystem::CreateLocal();
  auto handle = local_fs->OpenFile(
    path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
  handle->Write(QueryContext(), const_cast<char*>(content.data()),
                content.size(), 0);
  handle->Sync();
}

idx_t CountCachedBlocks(ExternalFileCache& cache) {
  return cache.GetCachedFileInformation().size();
}

idx_t TotalCachedBytes(ExternalFileCache& cache) {
  idx_t total = 0;
  for (auto& info : cache.GetCachedFileInformation()) {
    total += info.nr_bytes;
  }
  return total;
}

void WaitPast(timestamp_t deadline) {
  while (Timestamp::GetCurrentTimestamp() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

TEST_F(ExternalCachePolicyTest, SmallFilesFetchedOnFirstRead) {
  auto recording_fs = std::make_unique<ReadRecordingFileSystem>();

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const idx_t FILE_SIZE = 3 * BLOCK_SIZE + 50;
  auto content = MakeTestContent(FILE_SIZE);
  tests::CachingTestFile test_file(test_dir() / "test_efc_small_file.bin",
                                   content);

  CachingFileSystem cfs(*recording_fs);
  auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);

  ASSERT_EQ(ReadFull(*handle, 100, 2 * BLOCK_SIZE + 800),
            (content.substr(2 * BLOCK_SIZE + 800, 100)));
  ASSERT_EQ(recording_fs->TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{0, FILE_SIZE}}));
  ASSERT_EQ(CountCachedBlocks(cache), 4);
  ASSERT_EQ(TotalCachedBytes(cache), FILE_SIZE);
  ASSERT_EQ(ReadFull(*handle, 500, 100), (content.substr(100, 500)));
  ASSERT_EQ(ReadFull(*handle, 10, FILE_SIZE - 10),
            content.substr(FILE_SIZE - 10));
  ASSERT_TRUE((recording_fs->TakeReads().empty()));
}

TEST_F(ExternalCachePolicyTest, LargeFilesFetchOnlyRequestedBlocks) {
  auto recording_fs = std::make_unique<ReadRecordingFileSystem>();

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const tests::ScopedSetting external_file_cache_local_max_block_size{
    "external_file_cache_local_max_block_size", Value::UBIGINT(BLOCK_SIZE)};
  const idx_t FILE_SIZE = 3 * BLOCK_SIZE + 50;
  auto content = MakeTestContent(FILE_SIZE);
  tests::CachingTestFile test_file(test_dir() / "test_efc_cache_sized.bin",
                                   content);

  CachingFileSystem cfs(*recording_fs);
  auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);

  ASSERT_EQ(ReadFull(*handle, 100, 0), (content.substr(0, 100)));
  ASSERT_EQ(recording_fs->TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{0, BLOCK_SIZE}}));

  for (idx_t offset = 100; offset + 1000 <= BLOCK_SIZE; offset += 1000) {
    ASSERT_EQ(ReadFull(*handle, 1000, offset), (content.substr(offset, 1000)));
  }
  ASSERT_TRUE((recording_fs->TakeReads().empty()));

  ASSERT_EQ(ReadFull(*handle, 100, BLOCK_SIZE),
            (content.substr(BLOCK_SIZE, 100)));
  ASSERT_EQ(recording_fs->TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{BLOCK_SIZE, BLOCK_SIZE}}));

  ASSERT_EQ(ReadFull(*handle, 100, 2 * BLOCK_SIZE + 100),
            (content.substr(2 * BLOCK_SIZE + 100, 100)));
  ASSERT_EQ(
    recording_fs->TakeReads(),
    (std::vector<std::pair<idx_t, idx_t>>{{2 * BLOCK_SIZE, BLOCK_SIZE}}));

  ASSERT_EQ(ReadFull(*handle, 10, FILE_SIZE - 10),
            (content.substr(FILE_SIZE - 10, 10)));
  ASSERT_EQ(recording_fs->TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{3 * BLOCK_SIZE, 50}}));
  ASSERT_EQ(CountCachedBlocks(cache), 4);
}

TEST_F(ExternalCachePolicyTest, ReadsStopAtFileEnd) {
  auto recording_fs = std::make_unique<ReadRecordingFileSystem>();

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const tests::ScopedSetting external_file_cache_local_max_block_size{
    "external_file_cache_local_max_block_size", Value::UBIGINT(BLOCK_SIZE)};
  const idx_t FILE_SIZE = 2 * BLOCK_SIZE + 50;
  auto content = MakeTestContent(FILE_SIZE);
  tests::CachingTestFile test_file(test_dir() / "test_efc_past_end.bin",
                                   content);

  CachingFileSystem cfs(*recording_fs);
  auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);

  auto group = handle->Read(100, FILE_SIZE - 10);
  ASSERT_EQ(group.GetHandles().size(), 1);
  ASSERT_EQ(group.GetHandles()[0].Size(), 10);
  std::string tail(10, '\0');
  group.CopyTo(reinterpret_cast<data_ptr_t>(&tail[0]), 10);
  ASSERT_EQ(tail, content.substr(FILE_SIZE - 10));
  ASSERT_EQ(recording_fs->TakeReads(),
            (std::vector<std::pair<idx_t, idx_t>>{{2 * BLOCK_SIZE, 50}}));

  ASSERT_TRUE((handle->Read(10, FILE_SIZE).GetHandles().empty()));
  ASSERT_TRUE((recording_fs->TakeReads().empty()));
  ASSERT_EQ(CountCachedBlocks(cache), 1);
}

TEST_F(ExternalCachePolicyTest, DisabledCacheBypassesBlocks) {
  auto tracking_fs = std::make_unique<SimpleTrackingFileSystem>();

  const idx_t FILE_SIZE = 16384;
  const auto content = MakeTestContent(FILE_SIZE);
  tests::CachingTestFile test_file(test_dir() / "test_efc_disabled.bin",
                                   content);

  CachingFileSystem cfs(*tracking_fs);
  cache.SetEnabled(false);
  ASSERT_TRUE((cache.GetCachedFileInformation().empty()));
  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, FILE_SIZE), content);
  }
  ASSERT_TRUE((cache.GetCachedFileInformation().empty()));
  cache.SetEnabled(true);
  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, FILE_SIZE), content);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 1);
}

TEST_F(ExternalCachePolicyTest, SequentialPositionSurvivesDisabling) {
  auto tracking_fs = std::make_unique<SimpleTrackingFileSystem>();

  const idx_t block_size = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string first_block(block_size, 'A');
  const std::string second_block(block_size, 'B');
  tests::CachingTestFile test_file(
    test_dir() / "test_efc_disabled_sequential_position.bin",
    first_block + second_block);

  FileOpenFlags flags = FileFlags::FILE_FLAGS_READ;
  flags.SetCachingMode(CachingMode::ALWAYS_CACHE);
  auto handle = CachedFile::Open(
    *tracking_fs, MakeTestOpenFileInfo(test_file.Path()), flags, nullptr);
  ASSERT_EQ(ReadSequential(*handle, block_size), first_block);
  const auto deadline =
    timestamp_t(Timestamp::GetCurrentTimestamp().value + 60 * 1000000LL);
  while (CountCachedBlocks(cache) < 2 &&
         Timestamp::GetCurrentTimestamp() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_EQ(CountCachedBlocks(cache), 2);

  cache.SetEnabled(false);
  ASSERT_EQ(ReadSequential(*handle, block_size), second_block);
}

TEST_F(ExternalCachePolicyTest, ConcurrentReadersAndModeChanges) {
  auto tracking_fs = std::make_unique<SimpleTrackingFileSystem>();

  constexpr idx_t FILE_SIZE = 2 * ExternalFileCache::DEFAULT_BLOCK_SIZE + 137;
  const auto content = MakeTestContent(FILE_SIZE);
  tests::CachingTestFile test_file(test_dir() / "test_efc_set_vs_read.bin",
                                   content);

  CachingFileSystem cfs(*tracking_fs);

  constexpr idx_t READER_COUNT = 4;
  constexpr idx_t SETTER_COUNT = 2;

  std::atomic<bool> stop{false};
  std::atomic<idx_t> mismatches{0};

  struct ReadFixture {
    idx_t off;
    idx_t len;
  };
  const std::array<ReadFixture, 5> FIXTURES = {{
    {0, 4096},
    {123, 8000},
    {ExternalFileCache::DEFAULT_BLOCK_SIZE - 8500, 17000},
    {FILE_SIZE - 1024, 1024},
    {0, FILE_SIZE},
  }};

  std::vector<std::thread> threads;
  threads.reserve(READER_COUNT + SETTER_COUNT);

  for (idx_t r = 0; r < READER_COUNT; r++) {
    threads.emplace_back([&, r] {
      auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                                 FileFlags::FILE_FLAGS_READ);
      idx_t i = r;
      while (!stop.load()) {
        const auto& fx = FIXTURES[i % FIXTURES.size()];
        if (ReadFull(*handle, fx.len, fx.off) !=
            content.substr(fx.off, fx.len)) {
          mismatches.fetch_add(1);
        }
        i++;
      }
    });
  }

  for (idx_t s = 0; s < SETTER_COUNT; s++) {
    threads.emplace_back([&, s] {
      idx_t i = s;
      while (!stop.load()) {
        cache.SetEnabled(i % 2 != 0);
        i++;
      }
    });
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  stop.store(true);
  for (auto& t : threads) {
    t.join();
  }
  ASSERT_EQ(mismatches.load(), 0);

  cache.SetEnabled(true);

  idx_t total_cached_bytes = 0;
  for (auto& info : cache.GetCachedFileInformation()) {
    ASSERT_LE(info.location + info.nr_bytes, FILE_SIZE);
    total_cached_bytes += info.nr_bytes;
  }

  ASSERT_LE(total_cached_bytes, FILE_SIZE);
  auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);
  ASSERT_EQ(ReadFull(*handle, FILE_SIZE), content);
}

TEST_F(ExternalCachePolicyTest, DisablingDropsBlocks) {
  auto tracking_fs = std::make_unique<SimpleTrackingFileSystem>();

  CachingFileSystem cfs(*tracking_fs);

  const auto content = MakeTestContent(ExternalFileCache::DEFAULT_BLOCK_SIZE);
  tests::CachingTestFile test_file(
    test_dir() / "test_efc_disable_drops_blocks.bin", content);

  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, content.size()), content);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 1);

  cache.SetEnabled(false);
  ASSERT_EQ(CountCachedBlocks(cache), 0);

  cache.SetEnabled(true);
  auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);
  ASSERT_EQ(ReadFull(*handle, content.size()), content);
  ASSERT_EQ(CountCachedBlocks(cache), 1);
}

TEST_F(ExternalCachePolicyTest, FreshnessWithoutValidators) {
  auto fresh_fs = std::make_unique<FreshnessOnlyFileSystem>();

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(BLOCK_SIZE, 'A');
  const std::string content_b(BLOCK_SIZE, 'B');
  tests::CachingTestFile test_file(test_dir() / "test_efc_freshness_reuse.bin",
                                   content_a);

  CachingFileSystem cfs(*fresh_fs);
  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_a);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 1);
  ExternalFileCacheFileInfo info;
  ASSERT_TRUE((cache.TryGetFile(test_file.Path(), info)));
  const auto original_valid_until = info.validation.cache_valid_until;
  WriteTestContent(test_file.Path(), content_b);
  fresh_fs->max_age_micros *= 2;
  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_a);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 1);
  ASSERT_TRUE((cache.TryGetFile(test_file.Path(), info)));
  ASSERT_EQ(info.validation.cache_valid_until, original_valid_until);
}

TEST_F(ExternalCachePolicyTest, InitialDeadlineWithoutValidation) {
  auto fresh_fs = std::make_unique<FreshnessOnlyFileSystem>();

  const auto max_age_micros = fresh_fs->max_age_micros;
  fresh_fs->max_age_micros = SHORT_MAX_AGE_MICROS;

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(BLOCK_SIZE, 'A');
  const std::string content_b(BLOCK_SIZE, 'B');
  const std::string content_c(BLOCK_SIZE, 'C');
  tests::CachingTestFile test_file(
    test_dir() / "test_efc_no_validation_freshness.bin", content_a);

  CachingFileSystem cfs(*fresh_fs);
  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_a);
  }

  const auto initial_deadline = timestamp_t(
    Timestamp::GetCurrentTimestamp().value + fresh_fs->max_age_micros);
  WaitPast(initial_deadline);
  ExternalFileCacheFileInfo info;
  EXPECT_FALSE((cache.TryGetFile(test_file.Path(), info)));

  fresh_fs->max_age_micros = max_age_micros;
  WriteTestContent(test_file.Path(), content_b);
  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_b);
  }
  ASSERT_TRUE((cache.TryGetFile(test_file.Path(), info)));
  ASSERT_NE(info.validation.cache_valid_until, std::nullopt);
  ASSERT_GT(*info.validation.cache_valid_until, initial_deadline);
  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_b);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 1);
  WriteTestContent(test_file.Path(), content_c);
  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_b);
  }
}

TEST_F(ExternalCachePolicyTest, FreshFileSizeChange) {
  auto fresh_fs = std::make_unique<FreshnessOnlyFileSystem>();

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(BLOCK_SIZE, 'A');
  const std::string content_b(BLOCK_SIZE * 2, 'B');
  tests::CachingTestFile test_file(
    test_dir() / "test_efc_freshness_size_change.bin", content_a);

  CachingFileSystem cfs(*fresh_fs);

  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_a);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 1);
  WriteTestContent(test_file.Path(), content_b);
  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(handle->GetFileSize(), content_b.size());
    ASSERT_EQ(ReadFull(*handle, content_b.size()), content_b);
  }
  ASSERT_EQ(TotalCachedBytes(cache), content_b.size());
}

TEST_F(ExternalCachePolicyTest, UnknownSizeDoesNotDistinguishVersions) {
  CacheValidationInfo tagged;
  tagged.version_tag = "v1";
  tagged.file_size = 1000;
  CacheValidationInfo current;
  current.version_tag = "v1";
  ASSERT_TRUE((CacheValidation::IsValid(tagged, current)));
  current.file_size = 1001;
  EXPECT_FALSE((CacheValidation::IsValid(tagged, current)));

  CacheValidationInfo fresh;
  fresh.file_size = 1000;
  fresh.cache_valid_until = timestamp_t::infinity();
  ASSERT_TRUE((CacheValidation::IsValid(fresh, CacheValidationInfo())));
  CacheValidationInfo resized;
  resized.file_size = 1001;
  EXPECT_FALSE((CacheValidation::IsValid(fresh, resized)));
}

TEST_F(ExternalCachePolicyTest, ChangedSizeWithUnchangedValidators) {
  for (bool has_tag : {true, false}) {
    for (bool grows : {true, false}) {
      UnchangedValidatorsFileSystem unchanged_fs(test_dir(), has_tag);

      const std::string short_content(1000, 'A');
      const std::string long_content(
        ExternalFileCache::DEFAULT_BLOCK_SIZE + 500, 'B');
      const auto& before = grows ? short_content : long_content;
      const auto& after = grows ? long_content : short_content;
      tests::CachingTestFile test_file(
        test_dir() / "test_efc_unchanged_validators.bin", before);

      CachingFileSystem cfs(unchanged_fs);
      const auto read_through_cache = [&](const std::string& content) {
        auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                                   FileFlags::FILE_FLAGS_READ);
        ASSERT_EQ(handle->GetFileSize(), content.size());
        ASSERT_EQ(ReadFull(*handle, content.size()), content);
        ASSERT_EQ(TotalCachedBytes(cache), content.size());
      };
      read_through_cache(before);
      FileSystem::CreateLocal()->RemoveFile(test_file.Path());
      WriteTestContent(test_file.Path(), after);
      read_through_cache(after);
      cache.ForgetFile(test_file.Path());
    }
  }
}
TEST_F(ExternalCachePolicyTest, LongLivedHandleExpires) {
  auto fresh_fs = std::make_unique<FreshnessOnlyFileSystem>();

  fresh_fs->max_age_micros = SHORT_MAX_AGE_MICROS;

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(BLOCK_SIZE, 'A');
  const std::string content_b(BLOCK_SIZE, 'B');
  tests::CachingTestFile test_file(
    test_dir() / "test_efc_freshness_long_lived_handle.bin", content_a);

  CachingFileSystem cfs(*fresh_fs);
  auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);
  ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_a);

  WaitPast(timestamp_t(Timestamp::GetCurrentTimestamp().value +
                       fresh_fs->max_age_micros));
  WriteTestContent(test_file.Path(), content_b);
  ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_b);
}

TEST_F(ExternalCachePolicyTest, LongLivedHandleWithValidatorsExpires) {
  auto validating_fs = std::make_unique<CachePolicyFileSystem>();

  const idx_t block_size = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(block_size, 'A');
  const std::string content_b(block_size, 'B');
  tests::CachingTestFile test_file(
    test_dir() / "test_efc_validator_freshness_long_lived_handle.bin",
    content_a);

  CachingFileSystem cfs(*validating_fs);
  validating_fs->cache_valid_until =
    timestamp_t(Timestamp::GetCurrentTimestamp().value + SHORT_MAX_AGE_MICROS);
  auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);
  ASSERT_EQ(ReadFull(*handle, block_size), content_a);
  ASSERT_EQ(validating_fs->stats_count, 1);

  WaitPast(validating_fs->cache_valid_until);
  WriteTestContent(test_file.Path(), content_b);

  ASSERT_EQ(ReadFull(*handle, block_size), content_b);
  ASSERT_EQ(validating_fs->stats_count, 1);
}

TEST_F(ExternalCachePolicyTest, ResponseShortensDeadline) {
  auto policy_fs = std::make_unique<CachePolicyFileSystem>();

  const idx_t block_size = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const idx_t size = 40 * block_size;
  const std::string content_a(size, 'A');
  const std::string content_b(size, 'B');
  tests::CachingTestFile test_file(test_dir() / "test_efc_earlier_deadline.bin",
                                   content_a);
  CachingFileSystem cfs(*policy_fs);

  const auto late =
    timestamp_t(Timestamp::GetCurrentTimestamp().value + 3600LL * 1000 * 1000);
  policy_fs->cache_valid_until = late;
  auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);
  ASSERT_EQ(ReadFull(*handle, block_size), (content_a.substr(0, block_size)));
  ExternalFileCacheFileInfo info;
  ASSERT_TRUE((cache.TryGetFile(test_file.Path(), info)));
  ASSERT_EQ(info.validation.cache_valid_until, late);

  const auto earlier = timestamp_t(late.value - 60LL * 1000 * 1000);
  policy_fs->cache_valid_until = earlier;
  ASSERT_EQ(ReadFull(*handle, block_size, size - block_size),
            content_a.substr(size - block_size));
  ASSERT_TRUE((cache.TryGetFile(test_file.Path(), info)));
  ASSERT_EQ(info.validation.cache_valid_until, earlier);

  policy_fs->cache_valid_until = late;
  ASSERT_EQ(ReadFull(*handle, block_size, block_size),
            (content_a.substr(block_size, block_size)));
  ASSERT_TRUE((cache.TryGetFile(test_file.Path(), info)));
  ASSERT_EQ(info.validation.cache_valid_until, earlier);

  const auto soon =
    timestamp_t(Timestamp::GetCurrentTimestamp().value + SHORT_MAX_AGE_MICROS);
  policy_fs->cache_valid_until = soon;
  ASSERT_EQ(ReadFull(*handle, block_size, 20 * block_size),
            (content_a.substr(20 * block_size, block_size)));
  WaitPast(soon);
  WriteTestContent(test_file.Path(), content_b);
  ASSERT_EQ(ReadFull(*handle, block_size), (content_b.substr(0, block_size)));
  EXPECT_FALSE((cache.TryGetFile(test_file.Path(), info)));
}

TEST_F(ExternalCachePolicyTest, UncacheableFile) {
  auto policy_fs = std::make_unique<CachePolicyFileSystem>();

  const idx_t block_size = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(block_size, 'A');
  const std::string content_b(block_size, 'B');
  tests::CachingTestFile test_file(test_dir() / "test_efc_no_store.bin",
                                   content_a);
  CachingFileSystem cfs(*policy_fs);

  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, block_size), content_a);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 1);

  WriteTestContent(test_file.Path(), content_b);
  policy_fs->cache_valid_until = timestamp_t::ninfinity();
  policy_fs->version_tag = "v2";
  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, block_size), content_b);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 0);
}

TEST_F(ExternalCachePolicyTest, ForbiddenReuseWithoutValidation) {
  auto policy_fs = std::make_unique<CachePolicyFileSystem>();

  policy_fs->cache_valid_until = timestamp_t::ninfinity();

  const idx_t block_size = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(block_size, 'A');
  const std::string content_b(block_size, 'B');
  tests::CachingTestFile test_file(
    test_dir() / "test_efc_no_reuse_no_validation.bin", content_a);
  CachingFileSystem cfs(*policy_fs);

  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, block_size), content_a);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 0);

  WriteTestContent(test_file.Path(), content_b);
  {
    auto handle = cfs.OpenFile(MakeTestOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, block_size), content_b);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 0);
}

TEST_F(ExternalCachePolicyTest, ExpiredFile) {
  auto fresh_fs = std::make_unique<FreshnessOnlyFileSystem>();

  fresh_fs->max_age_micros = -1000000;

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(BLOCK_SIZE, 'A');
  const std::string content_b(BLOCK_SIZE, 'B');
  tests::CachingTestFile test_file(
    test_dir() / "test_efc_freshness_expired.bin", content_a);

  CachingFileSystem cfs(*fresh_fs);

  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_a);
  }
  WriteTestContent(test_file.Path(), content_b);
  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_b);
  }
}

TEST_F(ExternalCachePolicyTest, WaitingReaderRefetchesWhenSharingIsForbidden) {
  auto policy_fs = std::make_unique<BlockingCachePolicyFileSystem>();

  const idx_t block_size = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content(block_size, 'A');
  tests::CachingTestFile test_file(test_dir() / "test_efc_loading_waiter.bin",
                                   content);
  CachingFileSystem cfs(*policy_fs);
  auto handle_a = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
  auto handle_b = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
  policy_fs->cache_valid_until = timestamp_t::ninfinity();
  policy_fs->BlockReads();

  std::string result_a;
  std::string result_b;
  std::thread reader_a([&] { result_a = ReadFull(*handle_a, block_size); });
  policy_fs->WaitForReadCount(1);

  absl::Mutex reader_b_lock;
  bool reader_b_is_started = false;
  std::thread reader_b([&] {
    {
      absl::MutexLock guard(reader_b_lock);
      reader_b_is_started = true;
    }
    result_b = ReadFull(*handle_b, block_size);
  });
  {
    absl::MutexLock guard(reader_b_lock);
    reader_b_lock.Await(absl::Condition(&reader_b_is_started));
  }
  policy_fs->ReleaseReads();

  reader_a.join();
  reader_b.join();
  ASSERT_EQ(result_a, content);
  ASSERT_EQ(result_b, content);
  ASSERT_EQ(policy_fs->GetReadCount(), 2);
  ASSERT_EQ(CountCachedBlocks(cache), 0);
}

TEST_F(ExternalCachePolicyTest, ContentResponseForbidsReuse) {
  auto policy_fs = std::make_unique<CachePolicyFileSystem>();

  const idx_t block_size = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(block_size, 'A');
  const std::string content_b(block_size, 'B');
  tests::CachingTestFile test_file(test_dir() / "test_efc_content_policy.bin",
                                   content_a);
  CachingFileSystem cfs(*policy_fs);

  auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);
  policy_fs->cache_valid_until = timestamp_t::ninfinity();
  ASSERT_EQ(ReadFull(*handle, block_size), content_a);
  ASSERT_EQ(CountCachedBlocks(cache), 0);

  WriteTestContent(test_file.Path(), content_b);
  ASSERT_EQ(ReadFull(*handle, block_size), content_b);
  ASSERT_EQ(CountCachedBlocks(cache), 0);
}

TEST_F(ExternalCachePolicyTest, MissingMetadata) {
  auto no_meta_fs = std::make_unique<NoMetadataFileSystem>();

  const idx_t BLOCK_SIZE = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(BLOCK_SIZE, 'A');
  const std::string content_b(BLOCK_SIZE * 2, 'B');
  tests::CachingTestFile test_file(test_dir() / "test_efc_no_metadata.bin",
                                   content_a);

  CachingFileSystem cfs(*no_meta_fs);
  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(handle->GetFileSize(), content_a.size());
    ASSERT_EQ(ReadFull(*handle, BLOCK_SIZE), content_a);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 0);
  WriteTestContent(test_file.Path(), content_b);
  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(handle->GetFileSize(), content_b.size());
    ASSERT_EQ(ReadFull(*handle, content_b.size()), content_b);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 0);
}

TEST_F(ExternalCachePolicyTest, ReadersRetainBlocksWhenVersionChanges) {
  auto policy_fs = std::make_unique<CachePolicyFileSystem>();

  const idx_t block_size = ExternalFileCache::DEFAULT_BLOCK_SIZE;
  const std::string content_a(block_size, 'A');
  const std::string content_b(block_size, 'B');
  tests::CachingTestFile test_file(test_dir() / "test_efc_drop_blocks.bin",
                                   content_a);
  CachingFileSystem cfs(*policy_fs);

  auto reader = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                             FileFlags::FILE_FLAGS_READ);
  auto group = reader->Read(block_size, 0);

  WriteTestContent(test_file.Path(), content_b);
  policy_fs->version_tag = "v2";
  {
    auto handle = cfs.OpenFile(MakeValidatingOpenFileInfo(test_file.Path()),
                               FileFlags::FILE_FLAGS_READ);
    ASSERT_EQ(ReadFull(*handle, block_size), content_b);
  }
  ASSERT_EQ(CountCachedBlocks(cache), 1);
  std::string held(block_size, '\0');
  group.CopyTo(reinterpret_cast<data_ptr_t>(&held[0]), block_size);
  ASSERT_EQ(held, content_a);
}

}  // namespace
}  // namespace duckdb::cache_test
