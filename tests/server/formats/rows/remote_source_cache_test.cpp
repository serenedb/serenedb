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

#include "iresearch/io/cache/cached_file.hpp"
#include "iresearch/io/cache/read_ahead.hpp"
#include "server/formats/rows/remote.hpp"
#include "tests/iresearch/io/cache/external_file_cache_test_utils.hpp"

namespace duckdb::cache_test {
namespace {

class RemoteRowSourceCacheTest : public TestBase {};

TEST_F(RemoteRowSourceCacheTest,
       PrefetchContinuesWhileTheCurrentBatchIsBeingRead) {
  const tests::ScopedSetting cache_local{"cache_local_files",
                                         Value::BOOLEAN(true)};
  CountingSourceFileSystem fs;
  TestFile file(test_dir() / "remote_row_source_ahead.bin", 40 * BLOCK);
  OpenFileInfo info(file.path);
  info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  info.extended_info->options["validate_external_file_cache"] =
    Value::BOOLEAN(false);
  FileOpenFlags flags = FileFlags::FILE_FLAGS_READ;
  flags.SetCachingMode(CachingMode::ALWAYS_CACHE);
  auto handle = CachedFile::Open(fs, info, flags, nullptr);
  RemoteRowSource source(*handle, 40 * BLOCK, Allocator::DefaultAllocator(),
                         irs::Runtime::Get().Scheduler());
  ASSERT_TRUE(CachedFile::HandleOf(*handle));
  auto cursor = source.Cursor();
  fs.Hold(true);
  absl::Cleanup release = [&] { fs.Hold(false); };
  fs.ReleaseRead(0);
  fs.ReleaseRead(8 * BLOCK);
  std::vector<uint8_t> bytes(40 * BLOCK);
  ASSERT_EQ(cursor->Read(char_ptr_cast(bytes.data()), 8 * BLOCK, 0), 8 * BLOCK);
  ASSERT_EQ(cursor->Read(char_ptr_cast(bytes.data() + 8 * BLOCK), 1, 8 * BLOCK),
            1);
  fs.AwaitReads(3);
  auto reads = fs.TakeReads();
  std::sort(reads.begin(), reads.end());
  ASSERT_EQ(
    reads,
    (std::vector<std::pair<idx_t, idx_t>>{
      {0, 8 * BLOCK}, {8 * BLOCK, 16 * BLOCK}, {24 * BLOCK, 16 * BLOCK}}));
  fs.Hold(false);
  const idx_t rest = 40 * BLOCK - (8 * BLOCK + 1);
  ASSERT_EQ(cursor->Read(char_ptr_cast(bytes.data() + 8 * BLOCK + 1), rest,
                         8 * BLOCK + 1),
            rest);
  ASSERT_TRUE((HoldsExpectedBytesAt(bytes.data(), bytes.size(), 0)));
  ASSERT_TRUE((fs.TakeReads().empty()));
}

TEST_F(RemoteRowSourceCacheTest, ABatchCutShortIsAskedForAgain) {
  constexpr idx_t kBusy = ExternalFileCache::MAX_FILE_IN_FLIGHT;
  constexpr idx_t kBatch = ReadAhead::FIRST_BATCH_BYTES;
  constexpr idx_t kSize = kBusy + 4 * kBatch;
  constexpr idx_t kStep = idx_t(64) << 10;
  const tests::ScopedSetting cache_local{"cache_local_files",
                                         Value::BOOLEAN(true)};
  CountingSourceFileSystem fs;
  TestFile file(test_dir() / "remote_row_source_cut_short.bin", kSize);
  OpenFileInfo info(file.path);
  info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  info.extended_info->options["validate_external_file_cache"] =
    Value::BOOLEAN(false);
  FileOpenFlags flags = FileFlags::FILE_FLAGS_READ;
  flags.SetCachingMode(CachingMode::ALWAYS_CACHE);
  auto handle = CachedFile::Open(fs, info, flags, nullptr);
  RemoteRowSource source(*handle, kSize, Allocator::DefaultAllocator(),
                         irs::Runtime::Get().Scheduler());
  auto cached = CachedFile::HandleOf(*handle);
  ASSERT_TRUE(cached);
  fs.Hold(true);
  absl::Cleanup finish = [&] {
    fs.Hold(false);
    cached->Read(kBusy, 0);
  };
  for (idx_t offset = kBusy; offset < kSize; offset += BLOCK) {
    fs.ReleaseRead(offset);
  }
  const auto asked = cached->ReadAhead(kSize, 0, 0);
  ASSERT_TRUE(asked.IsValid());
  ASSERT_EQ(asked.GetIndex(), kBusy);
  auto cursor = source.Cursor();
  std::vector<uint8_t> bytes(kSize - kBusy);
  for (idx_t done = 0; done < bytes.size(); done += kStep) {
    ASSERT_EQ(
      cursor->Read(char_ptr_cast(bytes.data() + done), kStep, kBusy + done),
      kStep);
  }
  ASSERT_TRUE((HoldsExpectedBytesAt(bytes.data(), bytes.size(), kBusy)));
  auto reads = fs.TakeReads();
  std::erase_if(reads, [&](const std::pair<idx_t, idx_t>& read) {
    return read.first < kBusy;
  });
  std::sort(reads.begin(), reads.end());
  ASSERT_EQ(reads, (std::vector<std::pair<idx_t, idx_t>>{
                     {kBusy, kBatch},
                     {kBusy + kBatch, kBatch},
                     {kBusy + 2 * kBatch, kBatch},
                     {kBusy + 3 * kBatch, kBatch}}));
}

}  // namespace
}  // namespace duckdb::cache_test
