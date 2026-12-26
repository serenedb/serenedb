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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iterator>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "catalog/log.h"
#include "storage_versions.hpp"

namespace sdb::catalog {
namespace {

constexpr size_t kPayload = 100;

std::string Payload(char fill) { return std::string(kPayload, fill); }

std::string Half(char fill) { return std::string(Log::kChunkBytes / 2, fill); }

RecordBuffer Bytes(const std::string& payload) {
  RecordBuffer record;
  record.WriteData(reinterpret_cast<const uint8_t*>(payload.data()),
                   payload.size());
  record.MarkCatalog(0, payload.size());
  return record;
}

std::vector<std::vector<uint8_t>> Keep(
  std::span<const std::span<uint8_t>> parts) {
  std::vector<std::vector<uint8_t>> kept;
  for (const auto part : parts) {
    kept.emplace_back(part.begin(), part.end());
  }
  return kept;
}

class FailingFileSystem final : public duckdb::LocalFileSystem {
 public:
  bool fail_reads = false;
  bool fail_writes = false;
  bool fail_removal = false;

  void Read(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
            duckdb::idx_t location) final {
    if (fail_reads) {
      throw duckdb::IOException("the disk refused the read");
    }
    LocalFileSystem::Read(handle, buffer, nr_bytes, location);
  }

  int64_t Read(duckdb::FileHandle& handle, void* buffer,
               int64_t nr_bytes) final {
    if (fail_reads) {
      throw duckdb::IOException("the disk refused the read");
    }
    return LocalFileSystem::Read(handle, buffer, nr_bytes);
  }

  void Write(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
             duckdb::idx_t location) final {
    if (fail_writes) {
      throw duckdb::IOException("the disk refused the write");
    }
    LocalFileSystem::Write(handle, buffer, nr_bytes, location);
  }

  bool TryRemoveFile(const std::string& filename,
                     duckdb::optional_ptr<duckdb::FileOpener> opener) final {
    if (fail_removal) {
      throw duckdb::IOException("the disk refused the removal");
    }
    return LocalFileSystem::TryRemoveFile(filename, opener);
  }
};

class LogTest : public ::testing::Test {
 protected:
  void SetUp() final {
    _root = std::filesystem::temp_directory_path() /
            absl::StrCat("log_test_", ::getpid());
    _dir = _root / "wal";
    Reset();
  }

  void TearDown() final { std::filesystem::remove_all(_root); }

  void Reset() const {
    std::filesystem::remove_all(_root);
    std::filesystem::create_directories(_root);
  }

  std::filesystem::path SnapshotPath() const { return _root / "snapshot"; }

  std::unique_ptr<Log> Open() {
    _records.clear();
    _versions.clear();
    auto log =
      std::make_unique<Log>(*_fs, _dir.string(), SnapshotPath().string());
    _replayed = log->Replay(
      [&](std::span<uint8_t> payload, duckdb::StorageVersion version) {
        _records.emplace_back(payload.begin(), payload.end());
        _versions.push_back(version);
        return Log::Applied{.file_bytes = _file_bytes};
      },
      [](std::span<uint8_t> payload) { return payload; },
      [&] { _snapshot_records = _records.size(); });
    return log;
  }

  duckdb::StorageVersion WalVersion(uint64_t number) const {
    uint64_t version = 0;
    const auto bytes = ReadBytes(number, 0, sizeof(version));
    std::memcpy(&version, bytes.data(), sizeof(version));
    return duckdb::StorageVersionFromDisk(version);
  }

  std::string Refusal() {
    try {
      Open();
    } catch (const irs::SqlException& e) {
      return e.what();
    }
    return {};
  }

  void ExpectRead(const ::tests::VersionCase& c, std::string_view file,
                  const std::vector<std::string>& records) {
    if (!c.reads) {
      const auto refusal = Refusal();
      EXPECT_NE(refusal.find(absl::StrCat(file, " '")), std::string::npos)
        << refusal;
      EXPECT_NE(refusal.find("has storage version"), std::string::npos)
        << refusal;
      return;
    }
    Open();
    EXPECT_EQ(_records, records);
    EXPECT_EQ(_versions,
              std::vector(records.size(), ::tests::SdbVersion(c.data)));
  }

  static void Snapshot(Log& log, Lsn covered, bool clean = false,
                       std::span<const uint64_t> segments = {}) {
    Snapshot(log, Log::Position{.lsn = covered}, clean, segments);
  }

  static void Snapshot(Log& log, const Log::Position& covered,
                       bool clean = false,
                       std::span<const uint64_t> segments = {}) {
    log.WriteSnapshot(
      covered, 0, segments, {},
      [](std::span<uint8_t> payload) { return payload; }, &Keep, clean);
  }

  struct Written {
    Lsn begin = 0;
    Lsn end = 0;
  };

  static Written WriteUnsynced(Log& log, const std::string& payload) {
    const auto range = log.Reserve(payload.size(), 0);
    auto record = Bytes(payload);
    log.Write(range, record);
    return {.begin = range.begin, .end = range.end.lsn};
  }

  std::filesystem::path Chunk(uint64_t number) const {
    return _dir / Log::ChunkName(number);
  }

  void Overwrite(uint64_t number, uint64_t at, const std::string& bytes) const {
    std::fstream file{Chunk(number),
                      std::ios::in | std::ios::out | std::ios::binary};
    file.seekp(static_cast<std::streamoff>(at));
    file.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  }

  uint64_t Find(uint64_t number, const std::string& bytes) const {
    std::ifstream file{Chunk(number), std::ios::binary};
    const std::string content{std::istreambuf_iterator<char>{file}, {}};
    return content.find(bytes);
  }

  std::string ReadBytes(uint64_t number, uint64_t at, uint64_t size) const {
    std::ifstream file{Chunk(number), std::ios::binary};
    file.seekg(static_cast<std::streamoff>(at));
    std::string bytes(size, '\0');
    file.read(bytes.data(), static_cast<std::streamsize>(size));
    return bytes;
  }

  static void Damage(const std::filesystem::path& file,
                     const std::string& bytes) {
    std::ofstream{file, std::ios::binary | std::ios::trunc} << bytes;
  }

  std::unique_ptr<FailingFileSystem> _fs =
    std::make_unique<FailingFileSystem>();
  std::filesystem::path _root;
  std::filesystem::path _dir;
  std::vector<std::string> _records;
  size_t _snapshot_records = 0;
  uint64_t _file_bytes = 0;
  std::vector<duckdb::StorageVersion> _versions;
  Log::Replayed _replayed;
};

TEST_F(LogTest, ReplayFollowsTheChunks) {
  {
    auto log = Open();
    log->Append(Bytes(Half('A')));
    log->Append(Bytes(Half('B')));
    log->Append(Bytes(Half('C')));
  }
  EXPECT_TRUE(std::filesystem::exists(Chunk(2)));
  {
    auto log = Open();
    EXPECT_EQ(_records, (std::vector{Half('A'), Half('B'), Half('C')}));
    log->Append(Bytes(Payload('D')));
  }
  Open();
  EXPECT_EQ(_records,
            (std::vector{Half('A'), Half('B'), Half('C'), Payload('D')}));
  EXPECT_FALSE(std::filesystem::exists(Chunk(3)));
}

TEST_F(LogTest, ChunksAfterALostTailAreRemoved) {
  Written lost;
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    lost = WriteUnsynced(*log, Half('B'));
    WriteUnsynced(*log, Half('C'));
    WriteUnsynced(*log, Half('E'));
  }
  EXPECT_TRUE(std::filesystem::exists(Chunk(2)));
  Overwrite(0, Log::kChunkHeaderBytes + lost.begin,
            std::string(lost.end - lost.begin, '\0'));
  {
    auto log = Open();
    EXPECT_EQ(_records, std::vector{Payload('A')});
    EXPECT_FALSE(std::filesystem::exists(Chunk(1)));
    EXPECT_FALSE(std::filesystem::exists(Chunk(2)));
    log->Append(Bytes(Payload('D')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('D')}));
}

TEST_F(LogTest, ARecordAfterATornOneIsNotRevived) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    WriteUnsynced(*log, Payload('B'));
    WriteUnsynced(*log, Payload('C'));
  }
  Overwrite(0, Find(0, Payload('B')), std::string(1, 'X'));
  {
    auto log = Open();
    EXPECT_EQ(_records, std::vector{Payload('A')});
    log->Append(Bytes(Payload('D')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('D')}));
}

TEST_F(LogTest, ATornRecordLongerThanItsFileIsCleared) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    WriteUnsynced(*log, Payload('B'));
  }
  Overwrite(0, Find(0, Payload('B')) - sizeof(uint32_t),
            std::string(sizeof(uint32_t), '\xff'));
  Open();
  EXPECT_EQ(_records, std::vector{Payload('A')});
  EXPECT_EQ(Find(0, Payload('B')), std::string::npos);
}

TEST_F(LogTest, ChunksTheSnapshotCoversAreRemovedOnRestart) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Half('A')));
    log->Append(Bytes(Half('B')));
    Snapshot(*log, a);
  }
  EXPECT_TRUE(std::filesystem::exists(Chunk(0)));
  Open();
  EXPECT_EQ(_records, (std::vector{Half('A'), Half('B')}));
  EXPECT_FALSE(std::filesystem::exists(Chunk(0)));
  EXPECT_TRUE(std::filesystem::exists(Chunk(1)));
}

TEST_F(LogTest, ASnapshotOfTheWholeLogKeepsTheCurrentChunk) {
  {
    auto log = Open();
    log->Append(Bytes(Half('A')));
    const auto b = log->Append(Bytes(Half('B')));
    Snapshot(*log, b);
    log->DropCovered();
  }
  EXPECT_FALSE(std::filesystem::exists(Chunk(0)));
  EXPECT_TRUE(std::filesystem::exists(Chunk(1)));
  {
    auto log = Open();
    EXPECT_EQ(_records, (std::vector{Half('A'), Half('B')}));
    log->Append(Bytes(Payload('C')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Half('A'), Half('B'), Payload('C')}));
  EXPECT_FALSE(std::filesystem::exists(Chunk(2)));
}

TEST_F(LogTest, ASnapshotReplacesThePreviousOne) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a);
    const auto first = std::filesystem::file_size(SnapshotPath());
    const auto b = log->Append(Bytes(Payload('B')));
    Snapshot(*log, b);
    EXPECT_GT(std::filesystem::file_size(SnapshotPath()), first);
    log->Append(Bytes(Payload('C')));
  }
  EXPECT_EQ(std::distance(std::filesystem::directory_iterator{_root},
                          std::filesystem::directory_iterator{}),
            2);
  Open();
  EXPECT_TRUE(_replayed.snapshot);
  EXPECT_FALSE(_replayed.clean);
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B'), Payload('C')}));
}

TEST_F(LogTest, AnInterruptedReplaceKeepsThePreviousSnapshot) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a);
    log->Append(Bytes(Payload('B')));
  }
  const auto replacing = _root / "snapshot.tmp";
  std::ofstream{replacing} << "cut short by a crash";
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
  EXPECT_FALSE(std::filesystem::exists(replacing));
  EXPECT_TRUE(std::filesystem::exists(SnapshotPath()));
}

TEST_F(LogTest, ASnapshotWithoutItsLogIsRefused) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a);
  }
  std::filesystem::remove_all(_dir);
  EXPECT_THROW(Open(), irs::SqlException);
}

TEST_F(LogTest, ASnapshotAtTheStartOfItsChunkWithoutItsLogIsRefused) {
  {
    auto log = Open();
    Snapshot(*log, 0);
    log->Append(Bytes(Payload('A')));
  }
  std::filesystem::remove_all(_dir);
  EXPECT_THROW(Open(), irs::SqlException);
}

TEST_F(LogTest, AWalFileThatEndsBeforeItsSnapshotIsRefused) {
  {
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))));
  }
  std::filesystem::resize_file(Chunk(0), 2 * Log::kChunkHeaderBytes);
  const auto refusal = Refusal();
  EXPECT_NE(refusal.find("ends before LSN"), std::string::npos) << refusal;
}

TEST_F(LogTest, ADamagedSnapshotIsRefused) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a);
  }
  Damage(SnapshotPath(), "cut short");
  EXPECT_THROW(Open(), irs::SqlException);
}

TEST_F(LogTest, ASnapshotIsReadAcrossBuilds) {
  for (const auto& c : ::tests::kVersionCases) {
    SCOPED_TRACE(c.name);
    Reset();
    {
      const ::tests::FakeBuild writer{c.data, c.data, c.data};
      auto log = Open();
      Snapshot(*log, log->Append(Bytes(Payload('A'))), true);
      log->Clear();
    }
    const ::tests::FakeBuild reader{c.written, c.oldest, c.newest};
    ExpectRead(c, "snapshot", {Payload('A')});
  }
}

TEST_F(LogTest, AWalFileIsReadAcrossBuilds) {
  for (const auto& c : ::tests::kVersionCases) {
    SCOPED_TRACE(c.name);
    Reset();
    {
      const ::tests::FakeBuild writer{c.data, c.data, c.data};
      Open()->Append(Bytes(Payload('A')));
    }
    EXPECT_EQ(WalVersion(0), ::tests::SdbVersion(c.data));
    const ::tests::FakeBuild reader{c.written, c.oldest, c.newest};
    ExpectRead(c, "WAL file", {Payload('A')});
  }
}

TEST_F(LogTest, EveryWalFileStartsWithTheVersionOfItsBuild) {
  {
    auto log = Open();
    log->Append(Bytes(Half('A')));
    log->Append(Bytes(Half('B')));
  }
  EXPECT_EQ(WalVersion(0), duckdb::StorageVersion::SDB_LATEST);
  EXPECT_EQ(WalVersion(1), duckdb::StorageVersion::SDB_LATEST);
}

TEST_F(LogTest, ABuildAppendsOnlyToAWalFileOfItsVersion) {
  const auto v1 = ::tests::SdbVersion(1);
  const auto v2 = ::tests::SdbVersion(2);
  {
    const ::tests::FakeBuild old{1, 1, 1};
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))));
    log->Append(Bytes(Payload('B')));
  }
  {
    const ::tests::FakeBuild next{2, 1, 2};
    Open()->Append(Bytes(Payload('C')));
  }
  EXPECT_EQ(WalVersion(0), v1);
  EXPECT_EQ(WalVersion(1), v2);
  {
    const ::tests::FakeBuild next{2, 1, 2};
    Open();
    EXPECT_EQ(_records,
              (std::vector{Payload('A'), Payload('B'), Payload('C')}));
    EXPECT_EQ(_versions, (std::vector{v1, v1, v2}));
  }
  {
    const ::tests::FakeBuild old{1, 1, 1};
    const auto refusal = Refusal();
    EXPECT_NE(refusal.find(Chunk(1).string()), std::string::npos) << refusal;
  }
  {
    const ::tests::FakeBuild newer{2, 2, 2};
    const auto refusal = Refusal();
    EXPECT_NE(refusal.find("snapshot '"), std::string::npos) << refusal;
  }
  {
    const ::tests::FakeBuild next{2, 1, 2};
    auto log = Open();
    Snapshot(*log, log->End());
    log->DropCovered();
  }
  EXPECT_FALSE(std::filesystem::exists(Chunk(0)));
  {
    const ::tests::FakeBuild newer{2, 2, 2};
    Open();
    EXPECT_EQ(_records,
              (std::vector{Payload('A'), Payload('B'), Payload('C')}));
    EXPECT_EQ(_versions, (std::vector{v2, v2, v2}));
  }
}

TEST_F(LogTest, AWalFileWithoutItsHeaderEndsTheWal) {
  {
    Open()->Append(Bytes(Payload('A')));
  }
  Damage(Chunk(1), std::string(2 * Log::kChunkHeaderBytes, '\0'));
  {
    auto log = Open();
    EXPECT_EQ(_records, std::vector{Payload('A')});
    EXPECT_FALSE(std::filesystem::exists(Chunk(1)));
    log->Append(Bytes(Payload('B')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, AnEmptyWalFileEndsTheWal) {
  {
    Open()->Append(Bytes(Payload('A')));
  }
  Damage(Chunk(1), "");
  Open();
  EXPECT_EQ(_records, std::vector{Payload('A')});
  EXPECT_FALSE(std::filesystem::exists(Chunk(1)));
}

TEST_F(LogTest, ASnapshotKeepsTheIdentityOfItsServer) {
  const Log::Identity identity{.server_id = UniqueId::New(), .mock_nonce = {7}};
  const auto path = SnapshotPath().string();
  EXPECT_FALSE(Log::ReadHead(*_fs, path));
  {
    auto log = Open();
    EXPECT_FALSE(_replayed.identity);
    log->SetIdentity(identity);
    Snapshot(*log, log->Append(Bytes(Payload('A'))));
    EXPECT_FALSE(log->SnapshotClean());
  }
  const auto head = Log::ReadHead(*_fs, path);
  ASSERT_TRUE(head);
  EXPECT_EQ(head->identity, identity);
  EXPECT_FALSE(head->clean);
  {
    auto log = Open();
    EXPECT_EQ(_replayed.identity, identity);
    EXPECT_FALSE(log->SnapshotClean());
    log->SetIdentity(identity);
    Snapshot(*log, log->End(), true);
    EXPECT_TRUE(log->SnapshotClean());
    log->Clear();
  }
  const auto clean = Log::ReadHead(*_fs, path);
  ASSERT_TRUE(clean);
  EXPECT_EQ(clean->identity, identity);
  EXPECT_TRUE(clean->clean);
  EXPECT_TRUE(Open()->SnapshotClean());
  EXPECT_EQ(_replayed.identity, identity);
  std::filesystem::resize_file(SnapshotPath(), 4);
  EXPECT_THROW(Log::ReadHead(*_fs, path), irs::SqlException);
}

TEST_F(LogTest, ASnapshotListsTheSegmentsItHolds) {
  const std::vector<uint64_t> segments{7, 3, 11};
  const auto path = SnapshotPath().string();
  {
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))), false, segments);
    log->Append(Bytes(Payload('B')));
  }
  EXPECT_EQ(Log::ReadSegments(*_fs, path), segments);
  Open();
  EXPECT_EQ(_snapshot_records, 1);
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
  std::filesystem::resize_file(SnapshotPath(), 4);
  EXPECT_THROW(std::ignore = Log::ReadSegments(*_fs, path), irs::SqlException);
}

TEST_F(LogTest, ACleanSnapshotStartsWithoutTheLog) {
  {
    auto log = Open();
    log->Append(Bytes(Half('A')));
    const auto b = log->Append(Bytes(Half('B')));
    Snapshot(*log, b, true);
    log->Clear();
  }
  EXPECT_TRUE(std::filesystem::is_empty(_dir));
  {
    auto log = Open();
    EXPECT_TRUE(_replayed.clean);
    EXPECT_EQ(_records, (std::vector{Half('A'), Half('B')}));
    log->Append(Bytes(Payload('C')));
  }
  Open();
  EXPECT_FALSE(_replayed.clean);
  EXPECT_EQ(_records, (std::vector{Half('A'), Half('B'), Payload('C')}));
}

TEST_F(LogTest, ACleanSnapshotCountsOnlyOnceItsLogIsCleared) {
  {
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))), true);
  }
  {
    auto log = Open();
    EXPECT_FALSE(_replayed.clean);
    EXPECT_FALSE(log->SnapshotClean());
    EXPECT_EQ(_records, std::vector{Payload('A')});
    Snapshot(*log, log->End(), true);
    log->Clear();
  }
  const auto log = Open();
  EXPECT_TRUE(_replayed.clean);
  EXPECT_TRUE(log->SnapshotClean());
  EXPECT_EQ(_records, std::vector{Payload('A')});
}

TEST_F(LogTest, ADiscardedLogContinuesAfterTheSnapshot) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Half('A')));
    Snapshot(*log, a);
    log->Append(Bytes(Half('B')));
    log->Append(Bytes(Half('C')));
  }
  EXPECT_TRUE(std::filesystem::exists(Chunk(1)));
  Log::Discard(*_fs, _dir.string(), SnapshotPath().string());
  EXPECT_FALSE(std::filesystem::exists(Chunk(1)));
  {
    auto log = Open();
    EXPECT_FALSE(_replayed.clean);
    EXPECT_EQ(_records, std::vector{Half('A')});
    log->Append(Bytes(Payload('D')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Half('A'), Payload('D')}));
}

TEST_F(LogTest, NoLogIsDiscardedWithoutASnapshot) {
  {
    Open()->Append(Bytes(Payload('A')));
  }
  EXPECT_THROW(Log::Discard(*_fs, _dir.string(), SnapshotPath().string()),
               irs::SqlException);
  Open();
  EXPECT_EQ(_records, std::vector{Payload('A')});
}

TEST_F(LogTest, ANextChunkThatCannotBeWrittenIsNotUsed) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    _fs->fail_writes = true;
    _fs->fail_removal = true;
    EXPECT_THROW(log->PrepareNext(), duckdb::IOException);
    EXPECT_FALSE(log->HasNext());
    _fs->fail_writes = false;
    _fs->fail_removal = false;
    log->Append(Bytes(Payload('B')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, APinKeepsTheSnapshotItCopied) {
  const auto pin = (_root / "pin").string();
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a);
    log->Pin(pin);
    const auto b = log->Append(Bytes(Payload('B')));
    Snapshot(*log, b);
  }
  Log::Copy(*_fs, pin, SnapshotPath().string());
  Log::Discard(*_fs, _dir.string(), SnapshotPath().string());
  Open();
  EXPECT_EQ(_records, std::vector{Payload('A')});
}

TEST_F(LogTest, ARecordOverTheSizeLimitIsRefused) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    EXPECT_THROW(log->Reserve(size_t{1} << 32, 0), irs::SqlException);
    log->Append(Bytes(Payload('B')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, ARecordCopiedToAnotherLsnIsNotReplayed) {
  Lsn a = 0;
  Lsn b = 0;
  {
    auto log = Open();
    a = log->Append(Bytes(Payload('A')));
    b = log->Append(Bytes(Payload('B')));
  }
  Overwrite(0, Log::kChunkHeaderBytes + b,
            ReadBytes(0, Log::kChunkHeaderBytes + a, b - a));
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, ASnapshotReadsNoLogFile) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    const auto end = log->Append(Bytes(Payload('B')));
    _fs->fail_reads = true;
    Snapshot(*log, end);
    _fs->fail_reads = false;
    EXPECT_EQ(log->TailBytes(), 0);
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, ARestartKeepsTheCatalogPartsPastTheSnapshot) {
  Lsn end = 0;
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    end = log->Append(Bytes(Payload('B')));
  }
  {
    auto log = Open();
    EXPECT_EQ(log->TailBytes(), 2 * kPayload);
    _fs->fail_reads = true;
    Snapshot(*log, end);
    _fs->fail_reads = false;
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, AFoldedTailReachesTheNextSnapshot) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    const auto middle = log->Append(Bytes(Payload('B')));
    const auto end = log->Append(Bytes(Payload('C')));
    log->FoldTail(
      middle, [](std::span<uint8_t> payload) { return payload; }, &Keep);
    EXPECT_EQ(log->TailBytes(), kPayload);
    EXPECT_EQ(log->HistoryBytes(), 2 * kPayload);
    Snapshot(*log, end);
    EXPECT_EQ(log->TailBytes(), 0);
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B'), Payload('C')}));
}

TEST_F(LogTest, AFailedSnapshotLeavesTheTailToTheNextOne) {
  const auto replacing =
    std::filesystem::path{absl::StrCat(SnapshotPath().string(), ".tmp")};
  {
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))));
    const auto end = log->Append(Bytes(Payload('B')));
    std::filesystem::create_directory(replacing);
    EXPECT_ANY_THROW(Snapshot(*log, end));
    EXPECT_EQ(log->TailBytes(), kPayload);
    std::filesystem::remove(replacing);
    Snapshot(*log, end);
    EXPECT_EQ(log->TailBytes(), 0);
    log->DropCovered();
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, AFailedFoldLeavesTheTail) {
  auto log = Open();
  const auto end = log->Append(Bytes(Payload('A')));
  const auto refuse = [](std::span<const std::span<uint8_t>>)
    -> std::vector<std::vector<uint8_t>> {
    throw std::runtime_error{"compaction failed"};
  };
  EXPECT_THROW(
    log->FoldTail(
      end, [](std::span<uint8_t> payload) { return payload; }, refuse),
    std::runtime_error);
  EXPECT_EQ(log->TailBytes(), kPayload);
  EXPECT_EQ(log->HistoryBytes(), 0);
}

TEST_F(LogTest, AFoldAfterASnapshotTookTheTailCompactsNothing) {
  auto log = Open();
  const auto end = log->Append(Bytes(Payload('A')));
  Snapshot(*log, end);
  size_t compactions = 0;
  const auto compact = [&](std::span<const std::span<uint8_t>> parts) {
    ++compactions;
    return Keep(parts);
  };
  log->FoldTail(
    end, [](std::span<uint8_t> payload) { return payload; }, compact);
  EXPECT_EQ(compactions, 0);
  EXPECT_EQ(log->TailBytes(), 0);
  EXPECT_EQ(log->HistoryBytes(), kPayload);
}

TEST_F(LogTest, TheSizePastASnapshotCountsTheFilesOfItsRecords) {
  constexpr uint64_t kRecord = RecordBuffer::kFrameBytes + kPayload;
  const auto files = [](char fill, uint64_t bytes) {
    auto record = Bytes(Payload(fill));
    record.SetFileBytes(bytes);
    return record;
  };
  auto log = Open();
  EXPECT_EQ(log->PastSnapshot(log->End()), 0);
  log->Append(files('A', 1000));
  const auto a = log->End();
  EXPECT_EQ(a, (Log::Position{.lsn = kRecord, .file_bytes = 1000}));
  EXPECT_EQ(log->PastSnapshot(a), kRecord + 1000);
  log->Append(Bytes(Payload('B')));
  log->Append(files('C', 50));
  const auto c = log->End();
  EXPECT_EQ(c, (Log::Position{.lsn = 3 * kRecord, .file_bytes = 1050}));

  Snapshot(*log, a);
  EXPECT_EQ(log->Covered(), a);
  EXPECT_EQ(log->PastSnapshot(c), 2 * kRecord + 50);
  Snapshot(*log, c);
  EXPECT_EQ(log->PastSnapshot(c), 0);
  EXPECT_EQ(log->PastSnapshot(a), 0);
}

TEST_F(LogTest, ARestartCountsTheFilesPastTheSnapshotAgain) {
  Lsn a = 0;
  Lsn c = 0;
  {
    auto log = Open();
    a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a);
    log->Append(Bytes(Payload('B')));
    c = log->Append(Bytes(Payload('C')));
  }
  _file_bytes = 700;
  const auto log = Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B'), Payload('C')}));
  EXPECT_EQ(log->Covered(), Log::Position{.lsn = a});
  EXPECT_EQ(log->End(), (Log::Position{.lsn = c, .file_bytes = 1400}));
  EXPECT_EQ(log->PastSnapshot(log->End()), c - a + 1400);
}

TEST_F(LogTest, ARecordWithoutACatalogPartIsNotKept) {
  auto log = Open();
  const auto payload = Payload('A');
  RecordBuffer record;
  record.WriteData(reinterpret_cast<const uint8_t*>(payload.data()),
                   payload.size());
  log->Append(std::move(record));
  EXPECT_EQ(log->TailBytes(), 0);
}

TEST(RecordBufferTest, CopyCatalogSpansThePiecesOfTheBuffer) {
  std::string payload(size_t{4} << 20, '\0');
  for (size_t i = 0; i != payload.size(); ++i) {
    payload[i] = static_cast<char>(i * 7);
  }
  RecordBuffer record;
  record.WriteData(reinterpret_cast<const uint8_t*>(payload.data()),
                   payload.size());
  const size_t begin = 3;
  const size_t size = payload.size() - 10;
  record.MarkCatalog(begin, size);
  const auto copy = record.CopyCatalog();
  EXPECT_EQ(std::string(copy.begin(), copy.end()), payload.substr(begin, size));
  size_t pieces = 0;
  record.ForEachPayload([&](std::span<const uint8_t>) { ++pieces; });
  EXPECT_GT(pieces, 1);
}

}  // namespace
}  // namespace sdb::catalog
