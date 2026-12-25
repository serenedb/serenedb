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
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <compare>
#include <cstdint>
#include <exception>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/file_open_flags.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/handle_file_writer.hpp>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/common/memory_file_system.hpp>
#include <iresearch/common/memory_mapped_file.hpp>
#include <iresearch/common/open_file_info.hpp>
#include <iresearch/common/typedefs.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <iresearch/utils/default_init_allocator.hpp>
#include <span>
#include <string>
#include <vector>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::ExternalFileCache;
using duckdb::FileFlags;
using duckdb::FileSystem;
using duckdb::HandleFileWriter;
using duckdb::idx_t;
using duckdb::MemoryFileSystem;
using duckdb::OpenFileInfo;

constexpr idx_t kBlock = ExternalFileCache::DEFAULT_BLOCK_SIZE;

class MemoryFileSystemTest : public TestBase {
 protected:
  std::string TempDirectorySetting(const char* name) const {
    return absl::StrCat(
      "SET temp_directory=",
      duckdb::Value{(test_dir() / name).string()}.ToSQLString());
  }
};

uint8_t ByteAt(idx_t offset) {
  return static_cast<uint8_t>((offset * 13 + offset / kBlock) & 0xFF);
}

void FillBytes(std::span<uint8_t> data, idx_t offset) {
  for (auto& byte : data) {
    byte = ByteAt(offset++);
  }
}

bool HoldsBytes(const uint8_t* data, idx_t offset, idx_t size) {
  for (idx_t i = 0; i < size; ++i) {
    if (data[i] != ByteAt(offset + i)) {
      return false;
    }
  }
  return true;
}

void FillWriter(duckdb::FileWriter& writer, idx_t size) {
  for (idx_t written = 0; written < size;) {
    const auto window = writer.Window();
    ASSERT_NE(window.size, 0);
    const auto count =
      std::min({window.size, size - written, 1000 + written % 7000});
    FillBytes({window.data, count}, written);
    writer.Commit(count, 0);
    written += count;
  }
}

void WriteFile(FileSystem& fs, const std::string& path, idx_t size) {
  auto writer = fs.OpenFileWriter(path);
  FillWriter(*writer, size);
  writer->Close();
}

bool ReadsBack(FileSystem& fs, const std::string& path, idx_t size) {
  auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
  if (handle->GetFileSize() != size) {
    return false;
  }
  irs::ScratchVector<uint8_t> data(size);
  handle->Read(data.data(), size, 0);
  if (!HoldsBytes(data.data(), 0, size)) {
    return false;
  }
  const auto offset = size / 3;
  const auto length = std::min(3 * kBlock, size - offset);
  irs::ScratchVector<uint8_t> middle(length);
  handle->Read(middle.data(), length, offset);
  return HoldsBytes(middle.data(), offset, length);
}

TEST_F(MemoryFileSystemTest, ReadsBackBlockAndHeapFilesAtBlockBoundaries) {
  auto db = tests::NewInstance();
  MemoryFileSystem blocks{*db.instance};
  MemoryFileSystem heap;
  for (auto* fs : {&blocks, &heap}) {
    for (const auto size : std::array<idx_t, 6>{0, 1, kBlock - 1, kBlock,
                                                kBlock + 1, 5 * kBlock + 123}) {
      SCOPED_TRACE(size);
      const auto path = absl::StrCat("memory://files/f", size);
      WriteFile(*fs, path, size);
      ASSERT_TRUE(ReadsBack(*fs, path, size));
    }
  }
  auto& vfs = FileSystem::GetFileSystem(*db.instance);
  WriteFile(vfs, "memory://registered/data.bin", 3 * kBlock + 7);
  ASSERT_TRUE(ReadsBack(vfs, "memory://registered/data.bin", 3 * kBlock + 7));
}

TEST_F(MemoryFileSystemTest, RequiresWritersAndReportsMissingFiles) {
  auto db = tests::NewInstance();
  MemoryFileSystem fs{*db.instance};
  WriteFile(fs, "memory://once.bin", 100);
  ASSERT_ANY_THROW(
    fs.OpenFile("memory://once.bin", FileFlags::FILE_FLAGS_WRITE));
  ASSERT_ANY_THROW(fs.OpenFile(
    "memory://other.bin",
    FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE));
  ASSERT_FALSE(fs.FileExists("memory://other.bin"));
  duckdb::ErrorData missing;
  try {
    fs.OpenFile("memory://missing.bin", FileFlags::FILE_FLAGS_READ);
  } catch (const std::exception& ex) {
    missing = duckdb::ErrorData(ex);
  }
  ASSERT_TRUE(missing.HasError());
  ASSERT_EQ(missing.ExtraInfo().at("errno"), absl::StrCat(ENOENT));
  ASSERT_FALSE(fs.OpenFile(
    "memory://missing.bin",
    FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS));
}

TEST_F(MemoryFileSystemTest, HandlesSeekReadAndReportMetadata) {
  auto db = tests::NewInstance();
  MemoryFileSystem fs{*db.instance};
  WriteFile(fs, "memory://handle/data.bin", 100);
  ASSERT_TRUE(fs.FileExists("memory://handle/data.bin"));
  ASSERT_TRUE(fs.DirectoryExists("memory://handle/"));
  auto handle =
    fs.OpenFile("memory://handle/data.bin", FileFlags::FILE_FLAGS_READ);
  ASSERT_TRUE(handle->CanSeek());
  ASSERT_FALSE(handle->OnDiskFile());
  ASSERT_TRUE(fs.GetLastModifiedTime(*handle).IsFinite());
  handle->Seek(90);
  ASSERT_EQ(handle->SeekPosition(), 90);
  uint8_t data[20];
  ASSERT_EQ(handle->Read(data, 20), 10);
  ASSERT_TRUE(HoldsBytes(data, 90, 10));
  ASSERT_EQ(handle->Read(data, 20), 0);
  ASSERT_ANY_THROW(handle->Read(data, 20, 90));
  ASSERT_ANY_THROW(handle->Truncate(0));
  ASSERT_ANY_THROW(fs.RemoveFile("memory://handle/missing.bin"));
}

TEST_F(MemoryFileSystemTest, MappingsRejectWriteAccessAndAcceptHints) {
  MemoryFileSystem heap;
  WriteFile(heap, "memory://mapped/heap.bin", 100);
  ASSERT_ANY_THROW(heap.MemoryMapFile(
    OpenFileInfo{"memory://mapped/heap.bin"},
    FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE, {}));
  ASSERT_FALSE(heap.MemoryMapFile(
    OpenFileInfo{"memory://mapped/missing.bin"},
    FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS, {}));
  auto mapped = heap.MemoryMapFile(OpenFileInfo{"memory://mapped/heap.bin"},
                                   FileFlags::FILE_FLAGS_READ, {});
  mapped->Prefetch(0, 100);
  mapped->Evict(0, 100);
  mapped->Sync();
  ASSERT_FALSE(mapped->Trim(0, 100));
  ASSERT_TRUE(HoldsBytes(mapped->GetData(0, 100), 0, 100));
  mapped->Close();
  ASSERT_EQ(mapped->Size(), 0);
}

TEST_F(MemoryFileSystemTest, WritesInPlaceAndClosesIdempotently) {
  auto db = tests::NewInstance();
  MemoryFileSystem blocks{*db.instance};
  MemoryFileSystem heap;
  constexpr idx_t kSize = 3 * kBlock + 123;
  for (auto* fs : {&blocks, &heap}) {
    auto writer = fs->OpenFileWriter("memory://writer.bin");
    ASSERT_TRUE(writer);
    FillWriter(*writer, kSize);
    ASSERT_ANY_THROW(fs->Compact({"memory://writer.bin"}));
    writer->Close();
    writer->Close();
    ASSERT_TRUE(ReadsBack(*fs, "memory://writer.bin", kSize));
  }
  auto& vfs = FileSystem::GetFileSystem(*db.instance);
  auto forwarded = vfs.OpenFileWriter("memory://forwarded.bin");
  ASSERT_TRUE(forwarded);
  FillWriter(*forwarded, kBlock + 1);
  forwarded->Close();
  ASSERT_TRUE(ReadsBack(vfs, "memory://forwarded.bin", kBlock + 1));
}

TEST_F(MemoryFileSystemTest, LocalWriterAcceptsWindowedAndDirectWrites) {
  duckdb::LocalFileSystem local;
  const auto path = (test_dir() / "handle_writer.bin").string();
  constexpr idx_t kWindows = 3 * HandleFileWriter::BUFFER_SIZE + 123;
  constexpr idx_t kDirect = 2 * HandleFileWriter::BUFFER_SIZE + 7;
  auto writer = local.OpenFileWriter(path);
  ASSERT_TRUE(writer);
  FillWriter(*writer, kWindows);
  irs::ScratchVector<uint8_t> owned(kDirect);
  FillBytes(owned, kWindows);
  ASSERT_TRUE(writer->Append(owned.data(), kDirect));
  writer->Close();
  ASSERT_TRUE(ReadsBack(local, path, kWindows + kDirect));
}

TEST_F(MemoryFileSystemTest, AbortRemovesOnlyTheAbortedFile) {
  auto db = tests::NewInstance();
  MemoryFileSystem blocks{*db.instance};
  MemoryFileSystem heap;
  uint8_t byte = 1;
  for (auto* fs : {&blocks, &heap}) {
    auto aborted = fs->OpenFileWriter("memory://aborted.bin");
    FillWriter(*aborted, kBlock + 1);
    aborted->Abort();
    ASSERT_FALSE(fs->FileExists("memory://aborted.bin"));

    {
      auto dropped = fs->OpenFileWriter("memory://dropped.bin");
      FillWriter(*dropped, 10);
    }
    ASSERT_FALSE(fs->FileExists("memory://dropped.bin"));

    auto replaced = fs->OpenFileWriter("memory://replaced.bin");
    WriteFile(*fs, "memory://replaced.bin", 10);
    replaced->Abort();
    ASSERT_TRUE(ReadsBack(*fs, "memory://replaced.bin", 10));

    auto reader =
      fs->OpenFile("memory://replaced.bin", FileFlags::FILE_FLAGS_READ);
    ASSERT_ANY_THROW(reader->Write(&byte, 1));
  }
}

TEST_F(MemoryFileSystemTest, MapsClosedHeapFilesAndKeepsThemAliveAfterRemoval) {
  auto db = tests::NewInstance();
  MemoryFileSystem blocks{*db.instance};
  MemoryFileSystem heap;

  WriteFile(blocks, "memory://small.bin", kBlock - 10);
  ASSERT_TRUE(blocks.OpenBlockFile("memory://small.bin"));
  ASSERT_ANY_THROW(blocks.MemoryMapFile(OpenFileInfo{"memory://small.bin"},
                                        FileFlags::FILE_FLAGS_READ, {}));

  WriteFile(heap, "memory://heap.bin", 3 * kBlock);
  auto mapped = heap.MemoryMapFile(OpenFileInfo{"memory://heap.bin"},
                                   FileFlags::FILE_FLAGS_READ, {});
  ASSERT_TRUE(mapped);
  ASSERT_EQ(mapped->Size(), 3 * kBlock);
  ASSERT_TRUE(HoldsBytes(mapped->GetData(0, mapped->Size()), 0, 3 * kBlock));
  ASSERT_FALSE(heap.OpenBlockFile("memory://heap.bin"));

  heap.RemoveFile("memory://heap.bin");
  ASSERT_TRUE(HoldsBytes(mapped->GetData(0, mapped->Size()), 0, 3 * kBlock));

  WriteFile(heap, "memory://empty.bin", 0);
  auto empty = heap.MemoryMapFile(OpenFileInfo{"memory://empty.bin"},
                                  FileFlags::FILE_FLAGS_READ, {});
  ASSERT_TRUE(empty);
  ASSERT_EQ(empty->Size(), 0);

  auto writer = heap.OpenFileWriter("memory://growing.bin");
  FillWriter(*writer, 1);
  ASSERT_ANY_THROW(heap.MemoryMapFile(OpenFileInfo{"memory://growing.bin"},
                                      FileFlags::FILE_FLAGS_READ, {}));
  auto reader =
    heap.OpenFile("memory://growing.bin", FileFlags::FILE_FLAGS_READ);
  uint8_t byte = 0;
  ASSERT_ANY_THROW(reader->Read(&byte, 1, 0));
  writer->Close();
  auto grown = heap.MemoryMapFile(OpenFileInfo{"memory://growing.bin"},
                                  FileFlags::FILE_FLAGS_READ, {});
  ASSERT_EQ(grown->Size(), 1);
}

TEST_F(MemoryFileSystemTest, BorrowsAndMapsTheOriginalBytes) {
  auto db = tests::NewInstance();
  MemoryFileSystem blocks{*db.instance};
  MemoryFileSystem heap;
  irs::ScratchVector<uint8_t> bytes(3 * kBlock);
  FillBytes(bytes, 0);
  const std::string path = "memory://borrowed/index.bin";
  for (auto* fs : {&blocks, &heap}) {
    fs->AddFile(path, bytes.data(), bytes.size());
    ASSERT_FALSE(fs->OpenBlockFile(path));
    ASSERT_TRUE(ReadsBack(*fs, path, bytes.size()));
    auto mapped =
      fs->MemoryMapFile(OpenFileInfo{path}, FileFlags::FILE_FLAGS_READ, {});
    ASSERT_EQ(mapped->Size(), bytes.size());
    ASSERT_EQ(mapped->GetData(0, mapped->Size()), bytes.data());
    std::vector<std::string> listed;
    fs->ListFiles("memory://borrowed", [&](const std::string& name, bool) {
      listed.push_back(name);
    });
    ASSERT_EQ(listed, std::vector<std::string>{"index.bin"});
    ASSERT_ANY_THROW(fs->OpenFile(path, FileFlags::FILE_FLAGS_WRITE));
    fs->RemoveFile(path);
    ASSERT_FALSE(fs->FileExists(path));
  }
}

TEST_F(MemoryFileSystemTest, CompactionKeepsOldBlocksAndNewMappingsReadable) {
  auto db = tests::NewInstance();
  MemoryFileSystem fs{*db.instance};
  auto& cache = ExternalFileCache::Get(*db.instance);
  for (const auto size : std::array<idx_t, 4>{0, 1, kBlock, 5 * kBlock + 123}) {
    SCOPED_TRACE(size);
    const auto path = absl::StrCat("memory://compact/f", size);
    WriteFile(fs, path, size);
    auto blocks = fs.OpenBlockFile(path);
    ASSERT_TRUE(blocks);
    fs.Compact({path});
    ASSERT_FALSE(fs.OpenBlockFile(path));
    ASSERT_TRUE(ReadsBack(fs, path, size));
    auto mapped =
      fs.MemoryMapFile(OpenFileInfo{path}, FileFlags::FILE_FLAGS_READ, {});
    ASSERT_TRUE(mapped);
    ASSERT_EQ(mapped->Size(), size);
    if (size == 0) {
      continue;
    }
    ASSERT_TRUE(HoldsBytes(mapped->GetData(0, size), 0, size));
    auto pin = cache.Pin(*blocks, 0);
    ASSERT_TRUE(HoldsBytes(pin.Ptr(), 0, std::min(size, kBlock)));
    fs.Compact({path});
    fs.RemoveFile(path);
    ASSERT_TRUE(HoldsBytes(mapped->GetData(0, size), 0, size));
  }
  auto writer = fs.OpenFileWriter("memory://compact/open");
  ASSERT_ANY_THROW(fs.Compact({"memory://compact/open"}));
  ASSERT_ANY_THROW(fs.Compact({"memory://compact/missing"}));

  MemoryFileSystem heap;
  WriteFile(heap, "memory://heap.bin", kBlock + 1);
  heap.Compact({"memory://heap.bin"});
  ASSERT_TRUE(ReadsBack(heap, "memory://heap.bin", kBlock + 1));
}

TEST_F(MemoryFileSystemTest, CompactsGroupsOfFilesAtomically) {
  auto db = tests::NewInstance();
  MemoryFileSystem fs{*db.instance};
  const std::string closed = "memory://together/closed";
  const std::string open = "memory://together/open";
  WriteFile(fs, closed, kBlock + 1);
  auto writer = fs.OpenFileWriter(open);
  FillWriter(*writer, 2 * kBlock);
  ASSERT_ANY_THROW(fs.Compact({closed, open}));
  ASSERT_ANY_THROW(fs.Compact({closed, "memory://together/missing"}));
  ASSERT_TRUE(fs.OpenBlockFile(closed));
  writer->Close();
  fs.Compact({closed, open});
  ASSERT_FALSE(fs.OpenBlockFile(closed));
  ASSERT_FALSE(fs.OpenBlockFile(open));
  ASSERT_TRUE(ReadsBack(fs, closed, kBlock + 1));
  ASSERT_TRUE(ReadsBack(fs, open, 2 * kBlock));
}

TEST_F(MemoryFileSystemTest,
       VirtualFileSystemForwardsBlockLookupAndCompaction) {
  auto db = tests::NewInstance();
  auto& vfs = FileSystem::GetFileSystem(*db.instance);
  const std::string path = "memory://forwarded/file";
  WriteFile(vfs, path, kBlock + 1);
  ASSERT_TRUE(vfs.OpenBlockFile(path));
  vfs.Compact({path});
  ASSERT_FALSE(vfs.OpenBlockFile(path));
  ASSERT_TRUE(ReadsBack(vfs, path, kBlock + 1));

  const auto local = (test_dir() / "not_in_blocks.bin").string();
  WriteFile(vfs, local, 1);
  ASSERT_FALSE(vfs.OpenBlockFile(local));
  vfs.Compact({local});
  ASSERT_TRUE(ReadsBack(vfs, local, 1));
}

TEST_F(MemoryFileSystemTest, ChargesCacheBeforeAndAfterCompaction) {
  auto db = tests::NewInstance();
  auto& memory = FileSystem::GetFileSystem(*db.instance);
  auto& cache = ExternalFileCache::Get(*db.instance);
  const std::string path = "memory://tagged/file";
  constexpr idx_t kSize = 4 * kBlock;
  const auto before = cache.GetStatistics().used;
  WriteFile(memory, path, kSize);
  ASSERT_GE(cache.GetStatistics().used - before, kSize);
  memory.Compact({path});
  ASSERT_GE(cache.GetStatistics().used - before, kSize);
  memory.RemoveFile(path);
  ASSERT_EQ(cache.GetStatistics().used, before);
}

TEST_F(MemoryFileSystemTest, MapsCompactedFilesAfterAllWritersClose) {
  auto db = tests::NewInstance();
  duckdb::Connection con{db};
  ASSERT_NO_THROW(con.Query("SET memory_limit='48MB'")->ThrowIfError());
  ASSERT_NO_THROW(con.Query(TempDirectorySetting("memory_file_compact_spill"))
                    ->ThrowIfError());
  auto& fs = FileSystem::GetFileSystem(*db.instance);
  // At 128 KiB per block these three files fit in 48 MB. Check remapping here
  // and actual spill in the 1 MB case.
  constexpr idx_t kSize = 64 * kBlock + 5;
  std::array<std::string, 3> paths;
  for (idx_t i = 0; i < paths.size(); ++i) {
    auto& path = paths[i];
    path = absl::StrCat("memory://compact_spill/f", i);
    WriteFile(fs, path, kSize);
    fs.Compact({path});
  }
  for (const auto& path : paths) {
    auto mapped =
      fs.MemoryMapFile(OpenFileInfo{path}, FileFlags::FILE_FLAGS_READ, {});
    ASSERT_TRUE(HoldsBytes(mapped->GetData(0, kSize), 0, kSize));
  }
}

TEST_F(MemoryFileSystemTest, ListsAndRemovesDirectoriesByPrefix) {
  auto db = tests::NewInstance();
  MemoryFileSystem fs{*db.instance};
  WriteFile(fs, "memory://index/a", 10);
  WriteFile(fs, "memory://index/b", 20);
  WriteFile(fs, "memory://index/sub/c", 30);
  fs.CreateDirectory("memory://index/empty");
  ASSERT_TRUE(fs.DirectoryExists("memory://index"));
  ASSERT_TRUE(fs.DirectoryExists("memory://index/sub/"));
  ASSERT_FALSE(fs.DirectoryExists("memory://index/empty"));
  ASSERT_FALSE(fs.DirectoryExists("memory://other"));

  struct Entry {
    std::string name;
    bool is_dir;
    auto operator<=>(const Entry&) const = default;
  };
  std::vector<Entry> entries;
  ASSERT_TRUE(
    fs.ListFiles("memory://index", [&](const std::string& name, bool is_dir) {
      entries.emplace_back(name, is_dir);
    }));
  absl::c_sort(entries);
  const std::vector<Entry> expected = {
    {.name = "a", .is_dir = false},
    {.name = "b", .is_dir = false},
    {.name = "sub", .is_dir = true},
  };
  ASSERT_EQ(entries, expected);
  ASSERT_FALSE(fs.ListFiles("memory://other", [](const std::string&, bool) {}));
  ASSERT_ANY_THROW(fs.MoveFile("memory://index/a", "memory://index/z"));

  auto reader = fs.OpenFile("memory://index/a", FileFlags::FILE_FLAGS_READ);
  fs.RemoveFile("memory://index/a");
  ASSERT_FALSE(fs.FileExists("memory://index/a"));
  uint8_t data[10];
  reader->Read(data, 10, 0);
  ASSERT_TRUE(HoldsBytes(data, 0, 10));

  fs.RemoveDirectory("memory://index");
  ASSERT_FALSE(fs.DirectoryExists("memory://index"));
  ASSERT_FALSE(fs.FileExists("memory://index/sub/c"));
}

TEST_F(MemoryFileSystemTest, SpillsPastTheMemoryLimitAndReleasesSwap) {
  auto db = tests::NewInstance();
  duckdb::Connection con{db};
  ASSERT_NO_THROW(
    con.Query(TempDirectorySetting("memory_file_spill"))->ThrowIfError());
  ASSERT_NO_THROW(con.Query("SET memory_limit='1MB'")->ThrowIfError());
  auto& fs = FileSystem::GetFileSystem(*db.instance);
  auto& cache = ExternalFileCache::Get(*db.instance);
  const auto before = cache.GetStatistics();
  WriteFile(fs, "memory://spill/big.bin", 16 * kBlock + 99);
  ASSERT_GT(cache.GetStatistics().spilled, before.spilled);
  ASSERT_TRUE(ReadsBack(fs, "memory://spill/big.bin", 16 * kBlock + 99));

  fs.RemoveFile("memory://spill/big.bin");
  ASSERT_LE(cache.GetStatistics().used, before.used);
  ASSERT_EQ(duckdb::BufferManager::GetBufferManager(*db.instance).GetUsedSwap(),
            0);
}

}  // namespace
