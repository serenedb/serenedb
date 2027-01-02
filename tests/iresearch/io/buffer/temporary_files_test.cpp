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
#include <absl/base/config.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/standard_manager.hpp"
#include "iresearch/io/buffer/temporary_compression.hpp"
#include "iresearch/io/buffer/temporary_file_information.hpp"
#include "iresearch/io/buffer/temporary_file_manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/memory_file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

#ifdef ABSL_HAVE_MEMORY_SANITIZER
#include <sanitizer/msan_interface.h>
#endif

namespace {

class TemporaryFilesTest : public TestBase {};

uint8_t PatternByte(uint64_t round, duckdb::idx_t offset) {
  return static_cast<uint8_t>(round + offset / 4096);
}

uint8_t NoiseByte(duckdb::idx_t offset) {
  auto x = (offset + 1) * 0x9E3779B97F4A7C15ULL;
  x ^= x >> 29;
  x *= 0xBF58476D1CE4E5B9ULL;
  x ^= x >> 32;
  return static_cast<uint8_t>(x | 1);
}

bool IsOneCompressedBlock(std::span<const uint8_t> stored, size_t block_bytes) {
  using Compression = duckdb::TemporaryCompression;
  std::vector<uint8_t> block(block_bytes);
  return absl::c_any_of(
    std::array{Compression::Codec::LZ4, Compression::Codec::ZSTD_1},
    [&](Compression::Codec codec) {
      return Compression::Decompress(codec, stored.data(), stored.size(),
                                     block.data(), block.size());
    });
}

}  // namespace

TEST_F(TemporaryFilesTest, CompressedBlockWritesOnlyItsCompressedBytes) {
  duckdb::StandardBufferManager buffer_manager{(test_dir() / "temp").string()};
  auto& fs = irs::Runtime::Get().Files();
  const auto uncompressed_file =
    absl::StrCat("storage_", duckdb::DEFAULT_BLOCK_ALLOC_SIZE, "-");

  uint64_t compressed_blocks = 0;
  for (uint64_t round = 0; round < 32; ++round) {
    auto pinned = buffer_manager.Allocate(duckdb::MemoryTag::IN_MEMORY_TABLE,
                                          buffer_manager.GetBlockSize(), false);
    const auto header = pinned.GetFileBuffer().GetHeaderSize();
    const std::span bytes{pinned.GetFileBuffer().InternalBuffer(),
                          pinned.GetFileBuffer().AllocSize()};
    for (duckdb::idx_t i = 0; i < bytes.size(); ++i) {
      bytes[i] = PatternByte(round, i);
    }
    auto block = pinned.GetBlockHandle();
    pinned.Destroy();
    tests::EvictEverything();

    const auto files = buffer_manager.GetTemporaryFiles();
    ASSERT_EQ(files.size(), 1U);
    if (!absl::StrContains(files[0].path, uncompressed_file)) {
      ++compressed_blocks;
      auto handle =
        fs.OpenFile(files[0].path, duckdb::FileFlags::FILE_FLAGS_READ);
      std::vector<uint8_t> stored(handle->GetFileSize());
      handle->Read(stored.data(), stored.size(), 0);
      EXPECT_TRUE(IsOneCompressedBlock(stored, bytes.size()));
    }

    auto reloaded = buffer_manager.Pin(block);
    const auto* reloaded_bytes = reloaded.GetFileBuffer().InternalBuffer();
    ASSERT_EQ(reloaded.GetFileBuffer().AllocSize(), bytes.size());
    for (duckdb::idx_t i = header; i < bytes.size(); ++i) {
      ASSERT_EQ(reloaded_bytes[i], PatternByte(round, i)) << i;
    }
  }
  EXPECT_GT(compressed_blocks, 0U);
}

TEST_F(TemporaryFilesTest, ASpillCanRetryWithoutCompression) {
  constexpr auto size = duckdb::DEFAULT_BLOCK_ALLOC_SIZE;
  std::atomic<duckdb::idx_t> used = 0;
  duckdb::TemporaryFileManager files{test_dir().string(), used, "retry_"};
  files.SetMaxSwapSpace(size);
  duckdb::FileBuffer buffer{duckdb::BlockAllocator::Get(),
                            duckdb::FileBufferType::MANAGED_BUFFER, size, 0};
  std::memset(buffer.InternalBuffer(), 42, size);
  const auto write = [&] {
    return files.WriteTemporaryBuffer({}, duckdb::MemoryTag::IN_MEMORY_TABLE, 1,
                                      buffer, size);
  };
  {
    const tests::MemoryLimit limit{0};
    EXPECT_THROW(write(), irs::OutOfMemory);
    EXPECT_FALSE(files.HasTemporaryBuffer(1));
    EXPECT_EQ(0, used.load());
  }
  {
    const tests::MemoryLimit limit{duckdb::TEMPORARY_BUFFER_SIZE_GRANULARITY};
    ASSERT_EQ(size, write());
    EXPECT_EQ(size, used.load());
  }
  const auto read = files.ReadTemporaryBuffer({}, 1, nullptr, nullptr, false);
  EXPECT_EQ(0,
            std::memcmp(buffer.InternalBuffer(), read->InternalBuffer(), size));
  EXPECT_EQ(0, used.load());
}

TEST_F(TemporaryFilesTest, CompactedMemoryFileSpillsOnlyItsBytes) {
  duckdb::MemoryFileSystem memory_files{duckdb::MemoryFileBacking::BLOCKS};
  const std::string path = "memory://compacted";
  std::vector<uint8_t> data(40000);
  for (size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<uint8_t>(i * 31 + 7);
  }
  {
    auto writer = memory_files.OpenFileWriter(path);
    const auto window = writer->Window();
    ASSERT_GE(window.size, data.size());
    std::memcpy(window.data, data.data(), data.size());
    writer->Commit(data.size(), 0);
    writer->Close();
  }
  memory_files.Compact({path});
  tests::EvictEverything();

  const auto size = 3 * sizeof(duckdb::idx_t) +
                    duckdb::Storage::DEFAULT_BLOCK_HEADER_SIZE + data.size();
  EXPECT_EQ(absl::c_count_if(irs::Runtime::Get().Buffers().GetTemporaryFiles(),
                             [&](const duckdb::TemporaryFileInformation& file) {
                               return absl::EndsWith(file.path, ".block") &&
                                      file.size == size;
                             }),
            1);

  auto handle = memory_files.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ);
  std::vector<uint8_t> read(data.size());
  handle->Read(read.data(), read.size(), 0);
  EXPECT_EQ(read, data);
}

TEST_F(TemporaryFilesTest, BlockFileCountsAsSpilledByItsQuery) {
  constexpr duckdb::idx_t kSize = 40000;
  constexpr duckdb::idx_t kUsed = 33000;
  duckdb::StandardBufferManager buffer_manager{(test_dir() / "temp").string()};
  duckdb::ClientContext context;
  tests::EvictEverything();
  auto pinned =
    buffer_manager.Allocate(duckdb::MemoryTag::IN_MEMORY_TABLE, kSize, false);
  const auto header = pinned.GetFileBuffer().GetHeaderSize();
  std::memset(pinned.GetDataMutable(), 1, kUsed);
  auto block = pinned.GetBlockHandle();
  block->GetMemory().SetUsedSize(kUsed);
  pinned.Destroy();

  buffer_manager.SetMemoryLimit(buffer_manager.GetUsedMemory());
  auto next =
    buffer_manager.Allocate(duckdb::QueryContext{context},
                            duckdb::MemoryTag::IN_MEMORY_TABLE, kSize, false);

  const auto files = buffer_manager.GetTemporaryFiles();
  ASSERT_EQ(files.size(), 1U);
  EXPECT_EQ(files[0].size, 3 * sizeof(duckdb::idx_t) + header + kUsed);
  EXPECT_EQ(context.counters.bytes_spilled, files[0].size);
#ifdef ABSL_HAVE_MEMORY_SANITIZER
  EXPECT_EQ(__msan_test_shadow(next.GetDataMutable(), kSize), 0);
#endif
}

TEST_F(TemporaryFilesTest, RejectsInconsistentBlockSize) {
  duckdb::StandardBufferManager buffer_manager{(test_dir() / "temp").string()};
  auto pinned =
    buffer_manager.Allocate(duckdb::MemoryTag::IN_MEMORY_TABLE, 40000, false);
  auto& buffer = pinned.GetFileBuffer();
  const auto size = buffer.Size();
  const auto header = buffer.GetHeaderSize();
  const auto allocation = buffer.AllocSize();
  std::memset(buffer.InternalBuffer(), 0, allocation);
  auto block = pinned.GetBlockHandle();
  pinned.Destroy();
  tests::EvictEverything();

  const auto files = buffer_manager.GetTemporaryFiles();
  ASSERT_EQ(files.size(), 1U);
  ASSERT_TRUE(absl::EndsWith(files[0].path, ".block"));
  auto& fs = irs::Runtime::Get().Files();
  const auto reject = [&](std::array<duckdb::idx_t, 3> sizes) {
    auto file = fs.OpenFile(files[0].path, duckdb::FileFlags::FILE_FLAGS_WRITE);
    file->Write(duckdb::QueryContext{}, sizes.data(), sizeof(sizes), 0);
    file.reset();
    EXPECT_THROW(buffer_manager.Pin(block), irs::DataCorrupted);
  };
  reject({size - 1, header, allocation});
  reject({size, allocation, allocation});
  reject({size, header, header - 1});
  reject({size, header, allocation + 1});
  reject({size, header, allocation - 1});
}

TEST_F(TemporaryFilesTest, WriteWithoutADirectoryNamesTheSetting) {
  duckdb::StandardBufferManager standard{(test_dir() / "temp").string()};
  duckdb::BufferManager& buffer_manager = standard;
  auto pinned =
    buffer_manager.Allocate(duckdb::MemoryTag::IN_MEMORY_TABLE, 40000, false);
  buffer_manager.SetTemporaryDirectory("");
  try {
    buffer_manager.WriteTemporaryBuffer(
      duckdb::QueryContext{}, duckdb::MemoryTag::IN_MEMORY_TABLE,
      pinned.GetBlockHandle()->BlockId(), pinned.GetFileBuffer(),
      duckdb::optional_idx{});
    FAIL() << "wrote a buffer without a temporary directory";
  } catch (const irs::OutOfMemory& error) {
    const std::string_view message = error.what();
    EXPECT_TRUE(
      absl::StrContains(message, "no temporary directory is specified"))
      << message;
    EXPECT_TRUE(absl::StrContains(message, "temp_directory='/path/to/tmp.tmp'"))
      << message;
  }
  EXPECT_TRUE(buffer_manager.GetTemporaryFiles().empty());
}

TEST_F(TemporaryFilesTest, FailedBlockFileWriteReleasesItsSpace) {
  constexpr std::string_view kWriteFault = "temporary_block_file_write";
  if (!duckdb::FaultPoints::Arm(kWriteFault)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  duckdb::StandardBufferManager buffer_manager{(test_dir() / "temp").string()};
  auto pinned =
    buffer_manager.Allocate(duckdb::MemoryTag::IN_MEMORY_TABLE, 40000, false);
  const auto header = pinned.GetFileBuffer().GetHeaderSize();
  const std::span bytes{pinned.GetFileBuffer().InternalBuffer(),
                        pinned.GetFileBuffer().AllocSize()};
  for (duckdb::idx_t i = 0; i < bytes.size(); ++i) {
    bytes[i] = NoiseByte(i);
  }
  auto block = pinned.GetBlockHandle();
  pinned.Destroy();

  EXPECT_THROW(tests::EvictEverything(), irs::OutOfMemory);
  EXPECT_EQ(buffer_manager.GetUsedSwap(), 0U);
  EXPECT_TRUE(buffer_manager.GetTemporaryFiles().empty());

  duckdb::FaultPoints::Clear();
  tests::EvictEverything();
  EXPECT_EQ(buffer_manager.GetUsedSwap(),
            3 * sizeof(duckdb::idx_t) + bytes.size());

  auto reloaded = buffer_manager.Pin(block);
  EXPECT_EQ(buffer_manager.GetUsedSwap(), 0U);
  const auto* reloaded_bytes = reloaded.GetFileBuffer().InternalBuffer();
  for (duckdb::idx_t i = header; i < bytes.size(); ++i) {
    ASSERT_EQ(reloaded_bytes[i], NoiseByte(i)) << i;
  }
}
