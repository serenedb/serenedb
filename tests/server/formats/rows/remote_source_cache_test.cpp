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

#include "iresearch/io/cache/caching_file_system_wrapper.hpp"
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
  auto wrapper =
    std::make_shared<CachingFileSystemWrapper>(fs, CachingMode::ALWAYS_CACHE);
  OpenFileInfo info(file.path);
  info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  info.extended_info->options["validate_external_file_cache"] =
    Value::BOOLEAN(false);
  auto handle = wrapper->OpenFile(info, FileFlags::FILE_FLAGS_READ);
  RemoteRowSource source(*handle, 40 * BLOCK, Allocator::DefaultAllocator(),
                         irs::Runtime::Get().Scheduler());
  ASSERT_TRUE(CachingFileSystemWrapper::CachingHandle(*handle));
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

}  // namespace
}  // namespace duckdb::cache_test
