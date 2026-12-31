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
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/files/buffered_file_reader.hpp"
#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/io/files/virtual_file_system.hpp"
#include "iresearch/io/files/write_mode.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "tests/iresearch/io/files/file_system_test_utils.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::BufferedFileWriter;
using duckdb::CompressedFile;
using duckdb::data_t;
using duckdb::FileCompressionType;
using duckdb::FileFlags;
using duckdb::FileHandle;
using duckdb::FileReadTarget;
using duckdb::FileSystem;
using duckdb::FileWriteMode;
using duckdb::idx_t;
using duckdb::LocalFileSystem;
using duckdb::MappedFileAccess;
using duckdb::PageResidency;
using duckdb::QueryContext;
using duckdb::VirtualFileSystem;

class FileIOTest : public TestBase {};

void WriteNewFile(FileSystem& fs, const std::string& path,
                  std::span<data_t> data) {
  auto handle = fs.OpenFile(
    path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
  if (!data.empty()) {
    handle->Write(QueryContext(), data.data(), data.size(), 0);
  }
}

TEST_F(FileIOTest, MappedFilesAcceptReadAheadHints) {
  LocalFileSystem fs;
  const auto path = (test_dir() / "mapped_file_hints.bin").string();
  constexpr idx_t kSize = 1024 * 1024;
  {
    std::vector<data_t> data(kSize, 7);
    WriteNewFile(fs, path, data);
  }
  auto mapped = fs.MemoryMapFile(path, FileFlags::FILE_FLAGS_READ, {});
  ASSERT_EQ(mapped->Size(), kSize);
  mapped->Advise(MappedFileAccess::RANDOM);
  mapped->Advise(MappedFileAccess::SEQUENTIAL);
  mapped->Advise(MappedFileAccess::NORMAL);
  mapped->Prefetch(0, kSize);
  mapped->Prefetch(kSize + 10, 100);
  idx_t sum = 0;
  for (idx_t offset = 0; offset < kSize; offset += 512) {
    sum += mapped->GetData(offset, 1)[0];
  }
  ASSERT_EQ(sum, 7 * kSize / 512);
  mapped->Close();
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, ReadOnlyMappingsZeroFillTheRequestedTail) {
  LocalFileSystem fs;
  const auto path = (test_dir() / "mapped_file_tail.bin").string();
  for (const idx_t size : {0, 1, 4095, 4096, 65536, 65537}) {
    SCOPED_TRACE(size);
    std::vector<data_t> data(size, 0x5A);
    WriteNewFile(fs, path, data);
    auto mapped =
      fs.MemoryMapFile(path, FileFlags::FILE_FLAGS_READ, {.tail = 64});
    ASSERT_EQ(mapped->Size(), size);
    ASSERT_GE(mapped->Tail(), 64);
    const auto* bytes = mapped->GetData(0, size);
    ASSERT_TRUE(size == 0 || std::memcmp(bytes, data.data(), size) == 0);
    idx_t nonzero = 0;
    for (idx_t i = 0; i < mapped->Tail(); ++i) {
      nonzero += bytes[size + i] != 0;
    }
    ASSERT_EQ(nonzero, 0);
    mapped->Close();
    ASSERT_EQ(mapped->Tail(), 0);
  }
  auto plain = fs.MemoryMapFile(path, FileFlags::FILE_FLAGS_READ, {});
  ASSERT_EQ(plain->Tail(), 0);
  plain->Close();
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, MappingADirectoryFailsWithAndWithoutATail) {
  LocalFileSystem fs;
  const auto dir = (test_dir() / "unmappable_dir").string();
  fs.CreateDirectory(dir);
  const auto entry = fs.JoinPath(dir, "entry.bin");
  WriteNewFile(fs, entry, {});
  for (const idx_t tail : {0, 4096}) {
    SCOPED_TRACE(tail);
    ASSERT_THROW(
      fs.MemoryMapFile(dir, FileFlags::FILE_FLAGS_READ, {.tail = tail}),
      irs::IoError);
  }
  fs.RemoveFile(entry);
  fs.RemoveDirectory(dir);
}

TEST_F(FileIOTest, CachedMappingsReportCachedSubranges) {
  LocalFileSystem fs;
  const auto path = (test_dir() / "mapped_file_cached.bin").string();
  constexpr idx_t kSize = 256 * 1024 + 5;
  std::vector<data_t> data(kSize, 0x42);
  WriteNewFile(fs, path, data);
  auto mapped = fs.MemoryMapFile(path, FileFlags::FILE_FLAGS_READ, {});
  ASSERT_EQ(std::memcmp(mapped->GetData(0, kSize), data.data(), kSize), 0);
  if (mapped->IsCached(0, kSize)) {
    ASSERT_TRUE(mapped->IsCached(4097, 100));
    ASSERT_TRUE(mapped->IsCached(kSize - 1, 10));
    ASSERT_TRUE(mapped->IsCached(kSize, 10));
  }
  mapped->Release(0, kSize);
  ASSERT_EQ(std::memcmp(mapped->GetData(0, kSize), data.data(), kSize), 0);
  mapped->Close();
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, MappingsReadEvictedRangesBackFromTheFile) {
  LocalFileSystem fs;
  const auto path = (test_dir() / "mapped_file_evict.bin").string();
  constexpr idx_t kSize = 1024 * 1024 + 321;
  irs::ScratchVector<data_t> data(kSize);
  for (idx_t i = 0; i < kSize; ++i) {
    data[i] = static_cast<data_t>(i * 31 % 251);
  }
  WriteNewFile(fs, path, data);
  auto mapped = fs.MemoryMapFile(path, FileFlags::FILE_FLAGS_READ, {});
  ASSERT_EQ(std::memcmp(mapped->GetData(0, kSize), data.data(), kSize), 0);
  mapped->Evict(1000, kSize - 2000);
  mapped->Evict(0, kSize);
  mapped->Evict(kSize - 10, 100);
  mapped->Evict(kSize + 10, 100);
  ASSERT_EQ(std::memcmp(mapped->GetData(0, kSize), data.data(), kSize), 0);
  mapped->Close();
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, AnUnalignedPrefetchReadsItsLastPage) {
  LocalFileSystem fs;
  const auto path = (test_dir() / "mapped_file_unaligned.bin").string();
  constexpr idx_t kRequest = 128 * 1024;
  constexpr idx_t kStart = PageResidency::kPageSize / 2;
  {
    std::vector<data_t> data(4 * kRequest, 7);
    WriteNewFile(fs, path, data);
    fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE)->Sync();
  }
  auto mapped = fs.MemoryMapFile(path, FileFlags::FILE_FLAGS_READ, {});
  mapped->Evict(0, mapped->Size());
  const auto* last = mapped->GetData(kStart + kRequest - 1, 1);
  if (PageResidency::IsResident(last, 1)) {
    GTEST_SKIP() << "this file system keeps its pages in memory";
  }
  mapped->Prefetch(kStart, kRequest);
  const auto deadline = absl::Now() + absl::Seconds(10);
  while (!PageResidency::IsResident(last, 1) && absl::Now() < deadline) {
    absl::SleepFor(absl::Milliseconds(1));
  }
  EXPECT_TRUE(PageResidency::IsResident(last, 1));
  mapped->Close();
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, LocalScatteredReadsSpanMultipleSystemCalls) {
  LocalFileSystem fs;
  const auto path = (test_dir() / "scattered_read_many.bin").string();
  constexpr idx_t kSize = 2 * 1024 * 1024 + 77;
  irs::ScratchVector<data_t> data(kSize);
  for (idx_t i = 0; i < kSize; ++i) {
    data[i] = static_cast<data_t>(i * 31 % 251 + 1);
  }
  WriteNewFile(fs, path, data);
  auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
  std::vector<data_t> read(kSize, 0);
  std::vector<FileReadTarget> targets;
  constexpr idx_t kShortTargets = 3000;
  targets.reserve(kShortTargets + 6);
  idx_t offset = 100;
  const auto add = [&](idx_t bytes, bool skipped) {
    targets.emplace_back(skipped ? nullptr : read.data() + offset, bytes);
    offset += bytes;
  };
  add(1000, false);
  add(50, true);
  add(1024 * 1024, false);
  add(0, false);
  for (idx_t i = 0; i < kShortTargets; ++i) {
    add(7, i % 1500 == 1499);
  }
  add(kSize - offset - 300, true);
  add(200, false);
  fs.ReadScattered(*handle, targets, 100);

  std::fill_n(data.begin(), 100, 0);
  offset = 100;
  for (const auto& target : targets) {
    if (!target.data) {
      std::fill_n(data.begin() + offset, target.size, 0);
    }
    offset += target.size;
  }
  std::fill(data.begin() + offset, data.end(), 0);
  ASSERT_EQ(std::memcmp(read.data(), data.data(), kSize), 0);
  handle.reset();
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, LocalFilesReceiveDirectorySyncsAndWritebackHints) {
  LocalFileSystem fs;
  const auto directory = (test_dir() / "sync_directory").string();
  fs.CreateDirectory(directory);
  const auto path = fs.JoinPath(directory, "written.bin");
  {
    auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                      FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    std::vector<data_t> data(64 * 1024, 3);
    handle->Write(QueryContext(), data.data(), data.size(), 0);
    handle->HintWriteback(0, data.size());
    handle->Sync();
  }
  fs.SyncDirectory(directory);
  ASSERT_THROW(fs.SyncDirectory(fs.JoinPath(directory, "missing")),
               irs::UndefinedFile);
  VirtualFileSystem vfs;
  vfs.SyncDirectory(directory);
  fs.RemoveDirectory(directory);
}

// GetTotalWritten was the stream position. The separate file size check
// must include pending bytes without flushing before a write or truncation.
class BufferedWriterWithSize final : public BufferedFileWriter {
 public:
  using BufferedFileWriter::BufferedFileWriter;

  idx_t FileSize() { return handle->GetFileSize() + WindowSize(); }
};

TEST_F(FileIOTest, BufferedWritesContinueAfterTruncation) {
  LocalFileSystem fs;
  const auto path = (test_dir() / "truncated_writer.bin").string();
  fs.TryRemoveFile(path);
  const std::vector<data_t> kept(100 * 1024, 1);
  const std::vector<data_t> dropped(200 * 1024, 2);
  const std::vector<data_t> later(1024 * 1024, 3);
  constexpr idx_t kLaterWrites = 10;
  {
    BufferedWriterWithSize writer{fs, path};
    writer.WriteData(kept.data(), kept.size());
    writer.WriteData(dropped.data(), dropped.size());
    writer.Flush();
    writer.Truncate(kept.size());
    ASSERT_EQ(writer.FileSize(), kept.size());
    for (idx_t i = 0; i < kLaterWrites; ++i) {
      writer.WriteData(later.data(), later.size());
      writer.Flush();
    }
    ASSERT_EQ(writer.FileSize(), kept.size() + kLaterWrites * later.size());
    writer.Sync();
    writer.Close();
  }
  auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
  ASSERT_EQ(handle->GetFileSize(), kept.size() + kLaterWrites * later.size());
  irs::ScratchVector<data_t> read(kept.size() + later.size());
  handle->Read(QueryContext(), read.data(), read.size(), 0);
  ASSERT_EQ(std::memcmp(read.data(), kept.data(), kept.size()), 0);
  ASSERT_EQ(std::memcmp(read.data() + kept.size(), later.data(), later.size()),
            0);
  handle.reset();
  fs.RemoveFile(path);
}

#ifndef _WIN32
TEST_F(FileIOTest, BufferedWritesToACharacterDeviceCountEveryByte) {
  LocalFileSystem fs;
  BufferedFileWriter writer{fs, "/dev/null", FileFlags::FILE_FLAGS_WRITE};
  const std::vector<data_t> data(1024 * 1024, 7);
  for (idx_t i = 0; i < 10; ++i) {
    writer.WriteData(data.data(), data.size());
    writer.Flush();
  }
  ASSERT_EQ(writer.Position(), 10 * data.size());
  writer.Close();
}
#endif

irs::ScratchVector<data_t> ReadWholeFile(FileSystem& fs,
                                         const std::string& path) {
  auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
  irs::ScratchVector<data_t> bytes(handle->GetFileSize());
  handle->Read(QueryContext(), bytes.data(), bytes.size(), 0);
  return bytes;
}

idx_t AppendPattern(irs::ScratchVector<data_t>& bytes, idx_t size) {
  const auto from = bytes.size();
  bytes.resize(from + size);
  for (idx_t i = from; i < bytes.size(); ++i) {
    bytes[i] = static_cast<data_t>(i * 13 + i / 251);
  }
  return from;
}

TEST_F(FileIOTest, BufferedAndDirectWritesSurviveTruncationAndAppend) {
  LocalFileSystem fs;
  constexpr idx_t kBuffer = BufferedFileWriter::DIRECT_WRITE_SIZE;
  constexpr idx_t kSizes[] = {
    10,
    kBuffer,
    1,
    3 * kBuffer + 7,
    kBuffer - 18,
    50,
    kBuffer - 1,
    2 * kBuffer,
    100,
    kBuffer - 100,
    5,
  };
  const auto path = (test_dir() / "buffered_writer_sizes.bin").string();
  fs.TryRemoveFile(path);
  irs::ScratchVector<data_t> expected;
  expected.reserve(absl::c_accumulate(kSizes, kBuffer + 100 + 5));
  {
    BufferedWriterWithSize writer{fs, path};
    ASSERT_TRUE(writer.handle);
    for (const auto size : kSizes) {
      const auto from = AppendPattern(expected, size);
      writer.WriteData(expected.data() + from, size);
      ASSERT_EQ(writer.Position(), expected.size());
      ASSERT_EQ(writer.FileSize(), expected.size());
    }
    writer.Flush();
    const auto from = AppendPattern(expected, 100);
    writer.WriteData(expected.data() + from, 100);
    expected.resize(expected.size() - 40);
    writer.Truncate(expected.size());
    ASSERT_EQ(writer.FileSize(), expected.size());
    writer.Close();
    writer.Close();
    ASSERT_FALSE(writer.handle);
  }
  ASSERT_EQ(ReadWholeFile(fs, path), expected);
  {
    BufferedFileWriter writer{
      fs, path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_APPEND};
    const auto from = AppendPattern(expected, kBuffer + 5);
    writer.WriteData(expected.data() + from, kBuffer + 5);
    writer.Sync();
  }
  ASSERT_EQ(ReadWholeFile(fs, path), expected);
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, BufferedFileWriterChecksumsEachIntervalOfANewFile) {
  LocalFileSystem fs;
  constexpr idx_t kBuffer = BufferedFileWriter::DIRECT_WRITE_SIZE;
  const auto path = (test_dir() / "buffered_writer_in_place.bin").string();
  fs.TryRemoveFile(path);
  irs::ScratchVector<data_t> data;
  AppendPattern(data, 5 * kBuffer + 100);
  const auto crc = [&](idx_t from, idx_t to) {
    return static_cast<uint32_t>(absl::ComputeCrc32c(
      {duckdb::const_char_ptr_cast(data.data() + from), to - from}));
  };
  {
    BufferedFileWriter writer{fs, path, fs.OpenFileWriter(path)};
    ASSERT_FALSE(writer.handle);
    writer.WriteData(data.data(), 1000);
    ASSERT_EQ(writer.Checksum(), crc(0, 1000));
    writer.WriteData(data.data() + 1000, 10);
    writer.WriteData(data.data() + 1010, data.size() - 1010);
    ASSERT_EQ(writer.Checksum(), crc(1000, data.size()));
    ASSERT_EQ(writer.Checksum(), 0);
    ASSERT_EQ(writer.Position(), data.size());
    writer.Close();
  }
  ASSERT_EQ(ReadWholeFile(fs, path), data);
  fs.RemoveFile(path);

  idx_t written = 0;
  {
    BufferedFileWriter writer{fs, path, fs.OpenFileWriter(path)};
    constexpr idx_t kSizes[] = {
      7, kBuffer - 100, 300, kBuffer / 2, 1, kBuffer - 1, 9,
    };
    for (const auto size : kSizes) {
      writer.Write<data_t>(data[written]);
      writer.WriteData(data.data() + written + 1, size);
      written += size + 1;
    }
    ASSERT_EQ(writer.Checksum(), crc(0, written));
    writer.Close();
  }
  data.resize(written);
  ASSERT_EQ(ReadWholeFile(fs, path), data);
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, BufferedWritesThroughAHandleLeaveItToTheCaller) {
  LocalFileSystem fs;
  constexpr idx_t kBuffer = BufferedFileWriter::DIRECT_WRITE_SIZE;
  const auto path = (test_dir() / "buffered_writer_handle.bin").string();
  fs.TryRemoveFile(path);
  irs::ScratchVector<data_t> data;
  AppendPattern(data, 4 * kBuffer + 10);
  auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                    FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                    FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
  {
    BufferedFileWriter writer{*handle};
    ASSERT_EQ(writer.handle.get(), handle.get());
    writer.WriteData(data.data(), 10);
    writer.WriteData(data.data() + 10, 3 * kBuffer);
    writer.WriteData(data.data() + 10 + 3 * kBuffer, kBuffer);
    ASSERT_EQ(writer.Position(), data.size());
    writer.Flush();
  }
  ASSERT_EQ(handle->GetFileSize(), data.size());
  {
    BufferedFileWriter closed{*handle};
    closed.Close();
    ASSERT_FALSE(closed.handle);
    BufferedFileWriter dropped{*handle};
    dropped.WriteData(data.data() + 1, 10);
  }
  handle->Sync();
  handle->Close();
  ASSERT_EQ(ReadWholeFile(fs, path), data);
  fs.RemoveFile(path);
}

class UploadingFiles final : public LocalFileSystem {
 public:
  using LocalFileSystem::Write;

  explicit UploadingFiles(bool uploads) : _uploads{uploads} {}

  FileWriteMode GetWriteMode(FileHandle&) final {
    return _uploads ? FileWriteMode::CONCURRENT_SEQUENTIAL
                    : FileWriteMode::POSITIONAL;
  }
  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) final {
    sizes.push_back(static_cast<idx_t>(nr_bytes));
    LocalFileSystem::Write(handle, buffer, nr_bytes, location);
  }

  std::vector<idx_t> sizes;

 private:
  bool _uploads;
};

TEST_F(FileIOTest, LongWritesToABorrowedUploadGoThroughTheWindow) {
  constexpr idx_t kBuffer = BufferedFileWriter::DIRECT_WRITE_SIZE;
  const auto path = (test_dir() / "buffered_writer_upload.bin").string();
  irs::ScratchVector<data_t> data;
  AppendPattern(data, 3 * kBuffer + 5);
  const auto borrowed = [&](bool uploads) {
    UploadingFiles fs{uploads};
    auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                      FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    BufferedFileWriter writer{*handle};
    writer.WriteData(data.data(), data.size());
    writer.Flush();
    EXPECT_EQ(ReadWholeFile(fs, path), data);
    return fs.sizes;
  };
  EXPECT_EQ(borrowed(false), (std::vector<idx_t>{data.size()}));
  EXPECT_EQ(borrowed(true), (std::vector<idx_t>{kBuffer, kBuffer, kBuffer, 5}));
  UploadingFiles fs{true};
  BufferedFileWriter owner{fs, path, fs.OpenFileWriter(path)};
  owner.WriteData(data.data(), data.size());
  owner.Close();
  EXPECT_EQ(fs.sizes, (std::vector<idx_t>{data.size()}));
  fs.RemoveFile(path);
}

TEST_F(FileIOTest, ScatteredReadsFillBuffersInOrder) {
  constexpr idx_t kSize = 4096;
  auto fs = FileSystem::CreateLocal();
  const auto path = (test_dir() / "scattered_read.bin").string();
  irs::ScratchVector<data_t> bytes(kSize);
  for (idx_t i = 0; i < kSize; ++i) {
    bytes[i] = static_cast<data_t>(i * 31 + 7);
  }
  {
    auto handle = fs->OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                       FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    handle->Write(QueryContext(), bytes.data(), kSize, 0);
    handle->Sync();
  }
  VirtualFileSystem vfs;
  tests::OpenerFiles opened{vfs};
  FileSystem* wrappers[] = {
    fs.get(),
    &vfs,
    &opened,
  };
  for (auto* wrapper : wrappers) {
    for (const bool staged : {false, true}) {
      auto& file_system = *wrapper;
      auto handle = file_system.OpenFile(path, FileFlags::FILE_FLAGS_READ);
      std::array<data_t, 3> a;
      std::array<data_t, 1000> b;
      std::array<data_t, 97> c;
      constexpr idx_t kSkipped = 50;
      const FileReadTarget targets[] = {
        {.data = a.data(), .size = a.size()},
        {.data = nullptr, .size = kSkipped},
        {.data = b.data(), .size = b.size()},
        {.data = c.data(), .size = c.size()},
      };
      constexpr idx_t kLocation = 7;
      if (staged) {
        file_system.FileSystem::ReadScattered(*handle, targets, kLocation);
      } else {
        file_system.ReadScattered(*handle, targets, kLocation);
      }
      ASSERT_EQ(std::memcmp(a.data(), bytes.data() + kLocation, a.size()), 0);
      idx_t offset = kLocation + a.size() + kSkipped;
      for (const auto& part : std::span{targets}.subspan<2>()) {
        ASSERT_EQ(std::memcmp(part.data, bytes.data() + offset, part.size), 0);
        offset += part.size;
      }
      const FileReadTarget past_end[] = {
        {.data = b.data(), .size = b.size()},
        {.data = c.data(), .size = c.size()},
      };
      ASSERT_ANY_THROW(
        file_system.ReadScattered(*handle, past_end, kSize - 500));
    }
  }
  {
    auto write_only = fs->OpenFile(path, FileFlags::FILE_FLAGS_WRITE);
    std::array<data_t, 10> refused;
    const FileReadTarget targets[] = {
      {.data = refused.data(), .size = refused.size()},
    };
    ASSERT_THROW(fs->ReadScattered(*write_only, targets, 0), irs::IoError);
  }
  fs->RemoveFile(path);
}

TEST_F(FileIOTest, BufferedReaderContinuesFromEachSeek) {
  auto fs = FileSystem::CreateLocal();
  const auto path = (test_dir() / "buffered_reader_seek.bin").string();
  constexpr uint32_t kValues = 100000;
  {
    BufferedFileWriter writer{*fs, path};
    for (uint32_t i = 0; i < kValues; ++i) {
      writer.Write<uint32_t>(i);
    }
    writer.Sync();
    writer.Close();
  }
  // The reader now takes an open handle. Keep the path constructor's read lock.
  duckdb::BufferedFileReader reader{
    *fs, fs->OpenFile(
           path, FileFlags::FILE_FLAGS_READ | duckdb::FileLockType::READ_LOCK)};
  reader.Seek(sizeof(uint32_t) * 77777);
  ASSERT_EQ(reader.Read<uint32_t>(), 77777);
  reader.Seek(sizeof(uint32_t));
  ASSERT_EQ(reader.Read<uint32_t>(), 1);
  ASSERT_EQ(reader.Read<uint32_t>(), 2);
  fs->RemoveFile(path);
}

TEST_F(FileIOTest, FileSystemWrappersForwardWritersAndWritebackHints) {
  auto& vfs = *irs::Runtime::Get().Config().file_system;
  tests::OpenerFiles client{vfs};
  const auto path = (test_dir() / "wrapped_writer.bin").string();
  std::array<char, 5000> written;
  written.fill('w');
  {
    auto writer = client.OpenFileWriter(path);
    ASSERT_TRUE(writer);
    ASSERT_TRUE(writer->Append(duckdb::const_data_ptr_cast(written.data()),
                               written.size()));
    writer->Close();
  }
  auto handle = client.OpenFile(
    path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE);
  vfs.HintWriteback(*handle, 0, written.size());
  client.HintWriteback(*handle, 0, written.size());
  decltype(written) read;
  handle->Read(QueryContext(), read.data(), read.size(), 0);
  ASSERT_EQ(read, written);
  handle.reset();
  vfs.RemoveFile(path);
}

TEST_F(FileIOTest, GzipAndZstdRoundTripWritesOfDifferentSizes) {
  tests::OpenerFiles fs{*irs::Runtime::Get().Config().file_system};
  std::string data;
  data.reserve(3 * CompressedFile::PIECE_BYTES + 8);
  for (idx_t i = 0; data.size() < 3 * CompressedFile::PIECE_BYTES; ++i) {
    absl::StrAppend(&data, i * 7919 % 1000003, "\n");
  }
  constexpr idx_t kWrites[] = {
    CompressedFile::PIECE_BYTES,
    10,
    CompressedFile::PIECE_BYTES + 5,
    3,
  };
  for (const auto* extension : {".gz", ".zst"}) {
    SCOPED_TRACE(extension);
    const auto path =
      (test_dir() / absl::StrCat("written_in_pieces", extension)).string();
    {
      auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                        FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                        FileCompressionType::AUTO_DETECT);
      idx_t offset = 0;
      for (const auto size : kWrites) {
        fs.Write(*handle, data.data() + offset, static_cast<int64_t>(size));
        offset += size;
      }
      fs.Write(*handle, data.data() + offset,
               static_cast<int64_t>(data.size() - offset));
      handle->Close();
    }
    auto handle = fs.OpenFile(
      path, FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT);
    irs::ScratchVector<char> read(data.size() + 1);
    idx_t total = 0;
    while (true) {
      const auto got = fs.Read(*handle, read.data() + total,
                               static_cast<int64_t>(read.size() - total));
      if (got <= 0) {
        break;
      }
      total += static_cast<idx_t>(got);
    }
    ASSERT_EQ(std::string_view(read.data(), total), data);
  }
}

}  // namespace
