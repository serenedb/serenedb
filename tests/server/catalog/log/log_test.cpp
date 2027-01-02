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

#include <absl/cleanup/cleanup.h>
#include <absl/functional/any_invocable.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/storage_version.hpp"
#include "server/catalog/log/log.hpp"
#include "tests/iresearch/storage_versions.hpp"

namespace sdb::catalog {
namespace {

constexpr size_t kPayload = 100;

std::string Payload(char fill) { return std::string(kPayload, fill); }

std::string Half(char fill) { return std::string(Log::kChunkBytes / 2, fill); }

RecordBuffer Bytes(const std::string& payload) {
  RecordBuffer record;
  record.WriteData(reinterpret_cast<const uint8_t*>(payload.data()),
                   payload.size());
  return record;
}

std::vector<RecordBuffer> Records(std::span<const std::string> payloads) {
  std::vector<RecordBuffer> records;
  records.reserve(payloads.size());
  for (const auto& payload : payloads) {
    records.push_back(Bytes(payload));
  }
  return records;
}

class FailingFileSystem final : public duckdb::LocalFileSystem {
 public:
  bool fail_reads = false;
  bool fail_writes = false;
  bool fail_removal = false;
  size_t flushes = 0;

  void FileSync(duckdb::FileHandle& handle) final {
    ++flushes;
    LocalFileSystem::FileSync(handle);
  }

  void SyncDirectory(const std::string& directory,
                     duckdb::optional_ptr<duckdb::FileOpener> opener) final {
    ++flushes;
    LocalFileSystem::SyncDirectory(directory, opener);
  }

  void Read(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
            duckdb::idx_t location) final {
    if (fail_reads) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("the disk refused the read"));
    }
    LocalFileSystem::Read(handle, buffer, nr_bytes, location);
  }

  int64_t Read(duckdb::FileHandle& handle, void* buffer,
               int64_t nr_bytes) final {
    if (fail_reads) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("the disk refused the read"));
    }
    return LocalFileSystem::Read(handle, buffer, nr_bytes);
  }

  void Write(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
             duckdb::idx_t location) final {
    if (fail_writes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("the disk refused the write"));
    }
    LocalFileSystem::Write(handle, buffer, nr_bytes, location);
  }

  bool TryRemoveFile(const std::string& filename,
                     duckdb::optional_ptr<duckdb::FileOpener> opener) final {
    if (fail_removal) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("the disk refused the removal"));
    }
    return LocalFileSystem::TryRemoveFile(filename, opener);
  }
};

class WatchedFileSystem final : public duckdb::LocalFileSystem {
 public:
  static constexpr int64_t kFillBytes = int64_t{1} << 20;

  explicit WatchedFileSystem(absl::AnyInvocable<void()> before_change)
    : _before_change{std::move(before_change)} {}

  void Write(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
             duckdb::idx_t location) final {
    if (nr_bytes < kFillBytes) {
      _before_change();
    }
    const std::string_view bytes{static_cast<const char*>(buffer),
                                 static_cast<size_t>(nr_bytes)};
    const auto path = handle.GetPath();
    auto& writes = FileAt(path)->writes;
    const auto end = location + bytes.size();
    const bool zeros = bytes.front() == '\0' &&
                       bytes.substr(1) == bytes.substr(0, bytes.size() - 1);
    const bool blank =
      zeros && std::ranges::none_of(writes, [&](const auto& write) {
        return write.first < end &&
               location < write.first + write.second.size();
      });
    if (blank) {
      std::filesystem::resize_file(
        path, std::max<uint64_t>(end, std::filesystem::file_size(path)));
      return;
    }
    writes.emplace_back(location, bytes);
    LocalFileSystem::Write(handle, buffer, nr_bytes, location);
  }

  void FileSync(duckdb::FileHandle& handle) final {
    _before_change();
    auto& file = *FileAt(handle.GetPath());
    file.synced = file.writes.size();
    file.size = std::filesystem::file_size(handle.GetPath());
    ++_flushes;
  }

  void MoveFile(const std::string& source, const std::string& target,
                duckdb::optional_ptr<duckdb::FileOpener> opener) final {
    _before_change();
    LocalFileSystem::MoveFile(source, target, opener);
    FileAt(target) = FileAt(source);
    _files.erase(source);
  }

  bool TryRemoveFile(const std::string& filename,
                     duckdb::optional_ptr<duckdb::FileOpener> opener) final {
    _before_change();
    _files.erase(filename);
    return LocalFileSystem::TryRemoveFile(filename, opener);
  }

  void SyncDirectory(const std::string& directory,
                     duckdb::optional_ptr<duckdb::FileOpener>) final {
    _before_change();
    const auto synced = (std::filesystem::path{directory} / "file")
                          .lexically_normal()
                          .parent_path();
    std::erase_if(_names, [&](const auto& name) {
      return std::filesystem::path{name.first}.parent_path() == synced;
    });
    for (const auto& entry : std::filesystem::directory_iterator{synced}) {
      if (entry.is_regular_file()) {
        _names[entry.path().string()] = FileAt(entry.path().string());
      }
    }
    ++_flushes;
  }

  size_t Flushes() const noexcept { return _flushes; }

  void CopyWhatAPowerCutLeaves(const std::filesystem::path& from,
                               const std::filesystem::path& to) const {
    for (const auto& [name, file] : _names) {
      const auto path =
        to / std::filesystem::path{name}.lexically_relative(from);
      std::filesystem::create_directories(path.parent_path());
      std::ofstream copy{path, std::ios::binary};
      for (const auto& [at, bytes] :
           std::span{file->writes}.first(file->synced)) {
        copy.seekp(static_cast<std::streamoff>(at)) << bytes;
      }
      copy.close();
      std::filesystem::resize_file(path, file->size);
    }
  }

 private:
  struct WatchedFile {
    std::vector<std::pair<duckdb::idx_t, std::string>> writes;
    size_t synced = 0;
    uint64_t size = 0;
  };

  std::shared_ptr<WatchedFile>& FileAt(const std::string& path) {
    auto& file = _files[path];
    if (!file) {
      file = std::make_shared<WatchedFile>();
    }
    return file;
  }

  absl::AnyInvocable<void()> _before_change;
  std::map<std::string, std::shared_ptr<WatchedFile>> _files;
  std::map<std::string, std::shared_ptr<WatchedFile>> _names;
  size_t _flushes = 0;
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
        return false;
      });
    return log;
  }

  duckdb::StorageVersion WalVersion(uint64_t number) const {
    auto version = duckdb::StorageVersion::INVALID;
    const auto bytes = ReadBytes(number, 0, sizeof(version));
    std::memcpy(&version, bytes.data(), sizeof(version));
    return version;
  }

  std::string Refusal() {
    try {
      Open();
    } catch (const irs::SqlException& e) {
      return e.what();
    }
    return {};
  }

  void ExpectRead(const tests::VersionCase& c, std::string_view file,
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
              std::vector(records.size(), tests::SdbVersion(c.data)));
  }

  static void Snapshot(Log& log, Lsn covered,
                       const std::vector<std::string>& holds,
                       bool clean = false,
                       std::span<const uint64_t> segments = {}) {
    log.WriteSnapshot(covered, 0, segments, Records(holds), clean);
  }

  void StartOver() const {
    Log::StartOver(*_fs, _dir.string(),
                   Log::ReadHead(*_fs, SnapshotPath().string())->number);
  }

  struct Written {
    Lsn begin = 0;
    Lsn end = 0;
  };

  static Written WriteUnsynced(Log& log, const std::string& payload) {
    const auto range = log.Reserve(payload.size());
    auto record = Bytes(payload);
    log.Write(range, record);
    return {.begin = range.begin, .end = range.end};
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

TEST_F(LogTest, ChunksASnapshotLeftBehindAreRemovedAfterTheNextOne) {
  {
    auto log = Open();
    log->Append(Bytes(Half('A')));
    const auto b = log->Append(Bytes(Half('B')));
    Snapshot(*log, b, {Half('A'), Half('B')});
  }
  {
    auto log = Open();
    EXPECT_EQ(_records, (std::vector{Half('A'), Half('B')}));
    log->DropCovered();
    EXPECT_TRUE(std::filesystem::exists(Chunk(0)));
    Snapshot(*log, log->End(), {Half('A'), Half('B')});
    log->DropCovered();
    EXPECT_FALSE(std::filesystem::exists(Chunk(0)));
    EXPECT_TRUE(std::filesystem::exists(Chunk(1)));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Half('A'), Half('B')}));
}

TEST_F(LogTest, ASnapshotNamesTheFileOfTheLastRecordItCovers) {
  const auto named = [&] {
    return Log::ReadHead(*_fs, SnapshotPath().string())->number;
  };
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Half('A')));
    const auto b = WriteUnsynced(*log, Half('B'));
    EXPECT_EQ(b.begin, a);
    Snapshot(*log, a, {Half('A')});
    log->DropCovered();
    EXPECT_EQ(named(), 0);
    EXPECT_TRUE(std::filesystem::exists(Chunk(0)));
    log->Sync(b.end);
    Snapshot(*log, b.end, {Half('A'), Half('B')});
    log->DropCovered();
    EXPECT_EQ(named(), 1);
    EXPECT_FALSE(std::filesystem::exists(Chunk(0)));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Half('A'), Half('B')}));
}

TEST_F(LogTest, ASnapshotOfTheWholeLogKeepsTheCurrentChunk) {
  {
    auto log = Open();
    log->Append(Bytes(Half('A')));
    const auto b = log->Append(Bytes(Half('B')));
    Snapshot(*log, b, {Half('A'), Half('B')});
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
    Snapshot(*log, a, {Payload('A')});
    const auto first = std::filesystem::file_size(SnapshotPath());
    const auto b = log->Append(Bytes(Payload('B')));
    Snapshot(*log, b, {Payload('A'), Payload('B')});
    EXPECT_GT(std::filesystem::file_size(SnapshotPath()), first);
    EXPECT_EQ(log->SnapshotBytes(), std::filesystem::file_size(SnapshotPath()));
    log->Append(Bytes(Payload('C')));
  }
  EXPECT_EQ(std::distance(std::filesystem::directory_iterator{_root},
                          std::filesystem::directory_iterator{}),
            2);
  Open();
  EXPECT_FALSE(_replayed.clean);
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B'), Payload('C')}));
}

TEST_F(LogTest, OnlyWhatASnapshotHoldsIsReplayedOfWhatItCovers) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    const auto b = log->Append(Bytes(Payload('B')));
    log->Append(Bytes(Payload('C')));
    Snapshot(*log, b, {Payload('X')});
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('X'), Payload('C')}));
}

TEST_F(LogTest, AnInterruptedReplaceKeepsThePreviousSnapshot) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a, {Payload('A')});
    log->Append(Bytes(Payload('B')));
  }
  const auto replacing = _root / "snapshot.tmp";
  std::ofstream{replacing} << "cut short by a crash";
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
  EXPECT_FALSE(std::filesystem::exists(replacing));
  EXPECT_TRUE(std::filesystem::exists(SnapshotPath()));
}

TEST_F(LogTest, AFailedSnapshotLeavesTheLogAsItWas) {
  const auto replacing = _root / "snapshot.tmp";
  {
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))), {Payload('A')});
    const auto covered = log->Covered();
    const auto end = log->Append(Bytes(Payload('B')));
    std::filesystem::create_directory(replacing);
    EXPECT_ANY_THROW(Snapshot(*log, end, {Payload('A'), Payload('B')}));
    EXPECT_EQ(log->Covered(), covered);
    std::filesystem::remove(replacing);
  }
  {
    auto log = Open();
    EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
    Snapshot(*log, log->End(), {Payload('A'), Payload('B')});
    log->DropCovered();
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, ASnapshotWithoutItsLogIsRefused) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a, {Payload('A')});
  }
  std::filesystem::remove_all(_dir);
  EXPECT_THROW(Open(), irs::SqlException);
}

TEST_F(LogTest, ASnapshotAtTheStartOfItsChunkWithoutItsLogIsRefused) {
  {
    auto log = Open();
    Snapshot(*log, 0, {});
    log->Append(Bytes(Payload('A')));
  }
  std::filesystem::remove_all(_dir);
  EXPECT_THROW(Open(), irs::SqlException);
}

TEST_F(LogTest, AWalFileThatEndsBeforeItsSnapshotIsRefused) {
  {
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))), {Payload('A')});
  }
  std::filesystem::resize_file(Chunk(0), 2 * Log::kChunkHeaderBytes);
  const auto refusal = Refusal();
  EXPECT_NE(refusal.find("ends before LSN"), std::string::npos) << refusal;
}

TEST_F(LogTest, ADamagedSnapshotIsRefused) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a, {Payload('A')});
  }
  Damage(SnapshotPath(), "cut short");
  EXPECT_THROW(Open(), irs::SqlException);
}

TEST_F(LogTest, ASnapshotIsReadAcrossBuilds) {
  for (const auto& c : tests::kVersionCases) {
    SCOPED_TRACE(c.name);
    Reset();
    {
      const tests::FakeBuild writer{c.data, c.data, c.data};
      auto log = Open();
      Snapshot(*log, log->Append(Bytes(Payload('A'))), {Payload('A')}, true);
    }
    const tests::FakeBuild reader{c.written, c.oldest, c.newest};
    ExpectRead(c, "snapshot", {Payload('A')});
  }
}

TEST_F(LogTest, AWalFileIsReadAcrossBuilds) {
  for (const auto& c : tests::kVersionCases) {
    SCOPED_TRACE(c.name);
    Reset();
    {
      const tests::FakeBuild writer{c.data, c.data, c.data};
      Open()->Append(Bytes(Payload('A')));
    }
    EXPECT_EQ(WalVersion(0), tests::SdbVersion(c.data));
    const tests::FakeBuild reader{c.written, c.oldest, c.newest};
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
  const auto v1 = tests::SdbVersion(1);
  const auto v2 = tests::SdbVersion(2);
  const std::vector all{Payload('A'), Payload('B'), Payload('C')};
  {
    const tests::FakeBuild old{1, 1, 1};
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))), {Payload('A')});
    log->Append(Bytes(Payload('B')));
  }
  {
    const tests::FakeBuild next{2, 1, 2};
    Open()->Append(Bytes(Payload('C')));
  }
  EXPECT_EQ(WalVersion(0), v1);
  EXPECT_EQ(WalVersion(1), v2);
  {
    const tests::FakeBuild next{2, 1, 2};
    Open();
    EXPECT_EQ(_records, all);
    EXPECT_EQ(_versions, (std::vector{v1, v1, v2}));
  }
  {
    const tests::FakeBuild old{1, 1, 1};
    const auto refusal = Refusal();
    EXPECT_NE(refusal.find(Chunk(1).string()), std::string::npos) << refusal;
  }
  {
    const tests::FakeBuild newer{2, 2, 2};
    const auto refusal = Refusal();
    EXPECT_NE(refusal.find("snapshot '"), std::string::npos) << refusal;
  }
  {
    const tests::FakeBuild next{2, 1, 2};
    auto log = Open();
    Snapshot(*log, log->End(), all);
    log->DropCovered();
  }
  EXPECT_FALSE(std::filesystem::exists(Chunk(0)));
  {
    const tests::FakeBuild newer{2, 2, 2};
    Open();
    EXPECT_EQ(_records, all);
    EXPECT_EQ(_versions, (std::vector{v2, v2, v2}));
  }
}

TEST_F(LogTest, AStartFlushesWhatMayBeMissingOnTheDisk) {
  const auto open = [&](bool closed) {
    auto log =
      std::make_unique<Log>(*_fs, _dir.string(), SnapshotPath().string());
    _fs->flushes = 0;
    log->Replay(
      [&](std::span<uint8_t>, duckdb::StorageVersion) { return closed; });
    return log;
  };
  {
    const tests::FakeBuild old{1, 1, 1};
    Log::Create(*_fs, _dir.string(), SnapshotPath().string(),
                {.server_id = UniqueId::New()}, 0, {});
    {
      const auto log = open(false);
      EXPECT_EQ(_fs->flushes, 0) << "nothing was read";
      log->Append(Bytes(Payload('A')));
      EXPECT_EQ(_fs->flushes, 1);
    }
    open(false);
    EXPECT_EQ(_fs->flushes, 1) << "after a crash: the file";
    {
      const auto log = open(true);
      EXPECT_EQ(_fs->flushes, 0) << "after a stop: nothing before the append";
      log->Append(Bytes(Half('B')));
      EXPECT_EQ(_fs->flushes, 1);
      log->PrepareNext();
    }
    {
      const auto log = open(true);
      EXPECT_EQ(_fs->flushes, 0) << "the prepared file is kept";
      EXPECT_TRUE(log->HasNext());
      log->Append(Bytes(Half('C')));
      EXPECT_EQ(_fs->flushes, 2) << "the file of the closing record and the "
                                    "prepared one";
    }
    ASSERT_TRUE(std::filesystem::exists(Chunk(1)));
    open(true);
    EXPECT_EQ(_fs->flushes, 3) << "the closing record begins a file: all files "
                                  "and their names";
    open(false)->Append(Bytes(Payload('D')));
    const auto log = open(true);
    EXPECT_EQ(_fs->flushes, 0);
    log->Append(Bytes(Payload('E')));
    EXPECT_EQ(_fs->flushes, 1);
  }
  const tests::FakeBuild next{2, 1, 2};
  const auto log = open(true);
  EXPECT_EQ(_fs->flushes, 2) << "a new version: its file and the name of it";
  log->Append(Bytes(Payload('F')));
  EXPECT_EQ(_fs->flushes, 4)
    << "the file of the closing record and the new one";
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
    log->SetIdentity(identity);
    Snapshot(*log, log->Append(Bytes(Payload('A'))), {Payload('A')});
    EXPECT_FALSE(log->SnapshotClean());
  }
  const auto head = Log::ReadHead(*_fs, path);
  ASSERT_TRUE(head);
  EXPECT_EQ(head->identity, identity);
  EXPECT_FALSE(head->clean);
  {
    auto log = Open();
    EXPECT_FALSE(log->SnapshotClean());
    log->SetIdentity(identity);
    Snapshot(*log, log->End(), {Payload('A')}, true);
    EXPECT_TRUE(log->SnapshotClean());
  }
  const auto clean = Log::ReadHead(*_fs, path);
  ASSERT_TRUE(clean);
  EXPECT_EQ(clean->identity, identity);
  EXPECT_TRUE(clean->clean);
  EXPECT_TRUE(Open()->SnapshotClean());
  std::filesystem::resize_file(SnapshotPath(), 4);
  EXPECT_THROW(Log::ReadHead(*_fs, path), irs::SqlException);
}

TEST_F(LogTest, ASnapshotListsTheSegmentsItHolds) {
  const std::vector<uint64_t> segments{7, 3, 11};
  const auto path = SnapshotPath().string();
  {
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))), {Payload('A')}, false,
             segments);
    log->Append(Bytes(Payload('B')));
  }
  EXPECT_EQ(Log::ReadSegments(*_fs, path), segments);
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
  std::filesystem::resize_file(SnapshotPath(), 4);
  EXPECT_THROW(std::ignore = Log::ReadSegments(*_fs, path), irs::SqlException);
}

TEST_F(LogTest, ASnapshotHoldsRecordsOfEverySize) {
  constexpr size_t kWindow = size_t{64} << 10;
  constexpr size_t kSizes[]{
    1, kWindow - 9, kWindow, 100, 3 * kWindow + 1, size_t{9} << 20, 7,
  };
  std::vector<std::string> holds;
  for (const auto size : kSizes) {
    auto& payload = holds.emplace_back(size, '\0');
    for (size_t i = 0; i != size; ++i) {
      payload[i] = static_cast<char>(holds.size() * 31 + i * 7 + i / 251);
    }
  }
  {
    auto log = Open();
    Snapshot(*log, log->Append(Bytes(Payload('A'))), holds);
    EXPECT_EQ(log->SnapshotBytes(), std::filesystem::file_size(SnapshotPath()));
  }
  Open();
  EXPECT_EQ(_records, holds);
}

TEST_F(LogTest, ACleanSnapshotIsReadWithTheLogThatGoesOnFromIt) {
  {
    auto log = Open();
    log->Append(Bytes(Half('A')));
    const auto b = log->Append(Bytes(Half('B')));
    Snapshot(*log, b, {Half('A'), Half('B')}, true);
    log->Clear();
  }
  EXPECT_TRUE(std::filesystem::is_empty(_dir));
  EXPECT_NE(Refusal().find("which is missing"), std::string::npos);
  StartOver();
  {
    auto log = Open();
    EXPECT_TRUE(_replayed.clean);
    EXPECT_EQ(_records, (std::vector{Half('A'), Half('B')}));
    log->Append(Bytes(Payload('C')));
  }
  Open();
  EXPECT_FALSE(_replayed.clean);
  EXPECT_EQ(_records, (std::vector{Half('A'), Half('B'), Payload('C')}));
  std::filesystem::remove_all(_dir);
  EXPECT_NE(Refusal().find("which is missing"), std::string::npos);
}

TEST_F(LogTest, TheFirstSnapshotComesWithItsLog) {
  const Log::Identity identity{.server_id = UniqueId::New(), .mock_nonce = {7}};
  Log::Create(*_fs, _dir.string(), SnapshotPath().string(), identity, 42,
              Records(std::vector{Payload('A')}));
  const auto head = Log::ReadHead(*_fs, SnapshotPath().string());
  ASSERT_TRUE(head);
  EXPECT_EQ(head->identity, identity);
  EXPECT_FALSE(head->clean);
  EXPECT_TRUE(std::filesystem::exists(Chunk(head->number)));
  {
    auto log = Open();
    EXPECT_FALSE(_replayed.clean);
    EXPECT_EQ(_replayed.oids, 42);
    EXPECT_EQ(_records, std::vector{Payload('A')});
    log->Append(Bytes(Payload('B')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
  std::filesystem::remove_all(_dir);
  EXPECT_NE(Refusal().find("which is missing"), std::string::npos);
}

TEST_F(LogTest, ALogThatStartsOverContinuesAfterTheSnapshot) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Half('A')));
    Snapshot(*log, a, {Half('A')});
    log->Append(Bytes(Half('B')));
    log->Append(Bytes(Half('C')));
  }
  EXPECT_TRUE(std::filesystem::exists(Chunk(1)));
  StartOver();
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

TEST_F(LogTest, ANextChunkThatCannotBeWrittenIsNotUsed) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    _fs->fail_writes = true;
    _fs->fail_removal = true;
    EXPECT_THROW(log->PrepareNext(), irs::IoError);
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
    Snapshot(*log, a, {Payload('A')});
    log->Pin(pin);
    const auto b = log->Append(Bytes(Payload('B')));
    Snapshot(*log, b, {Payload('A'), Payload('B')});
  }
  Log::Copy(*_fs, pin, SnapshotPath().string());
  StartOver();
  Open();
  EXPECT_EQ(_records, std::vector{Payload('A')});
}

TEST_F(LogTest, ARestoredPinContinuesAsAnotherServer) {
  const auto pin = (_root / "pin").string();
  const Log::Identity before{.server_id = UniqueId::New(), .mock_nonce = {1}};
  const Log::Identity after{.server_id = UniqueId::New(), .mock_nonce = {2}};
  const std::vector<uint64_t> segments{7, 3};
  {
    auto log = Open();
    log->SetIdentity(before);
    const auto a = log->Append(Bytes(Half('A')));
    log->WriteSnapshot(a, 42, segments, Records(std::vector{Half('A')}), false);
    log->Pin(pin);
    log->Append(Bytes(Half('B')));
    log->Append(Bytes(Half('C')));
  }
  Log::Restore(*_fs, pin, _dir.string(), SnapshotPath().string(), after);
  const auto head = Log::ReadHead(*_fs, SnapshotPath().string());
  ASSERT_TRUE(head);
  EXPECT_EQ(head->identity, after);
  EXPECT_EQ(Log::ReadSegments(*_fs, SnapshotPath().string()), segments);
  {
    auto log = Open();
    EXPECT_FALSE(_replayed.clean);
    EXPECT_EQ(_replayed.oids, 42);
    EXPECT_EQ(_records, std::vector{Half('A')});
    log->Append(Bytes(Payload('D')));
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Half('A'), Payload('D')}));
  std::filesystem::remove(pin);
  EXPECT_THROW(
    Log::Restore(*_fs, pin, _dir.string(), SnapshotPath().string(), after),
    irs::SqlException);
}

TEST_F(LogTest, ACopyIsReadWithoutTheLog) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    log->WriteSnapshot(a, 42, {}, Records(std::vector{Payload('A')}), false);
    log->Append(Bytes(Payload('B')));
  }
  const auto read = [&](const std::string& dir) {
    std::vector<std::string> records;
    EXPECT_EQ(
      Log::Read(*_fs, dir, SnapshotPath().string(),
                [&](std::span<uint8_t> payload, duckdb::StorageVersion) {
                  records.emplace_back(payload.begin(), payload.end());
                }),
      42);
    return records;
  };
  EXPECT_EQ(read({}), std::vector{Payload('A')});
  EXPECT_EQ(read(_dir.string()), (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, OnlyRecordsThatChangeSomethingArePastTheSnapshot) {
  {
    auto log = Open();
    const auto a = log->Append(Bytes(Payload('A')));
    Snapshot(*log, a, {Payload('A')});
    log->Append(Bytes(Payload('B')));
  }
  const auto head = Log::ReadHead(*_fs, SnapshotPath().string());
  ASSERT_TRUE(head);
  const auto past = [&](char inert) {
    return Log::HoldsPast(
      *_fs, _dir.string(), *head,
      [&](std::span<uint8_t> payload) { return payload.front() == inert; });
  };
  EXPECT_FALSE(past('B'));
  EXPECT_TRUE(past('A'));
}

TEST_F(LogTest, ARecordOverTheSizeLimitIsRefused) {
  {
    auto log = Open();
    log->Append(Bytes(Payload('A')));
    EXPECT_THROW(log->Reserve(size_t{1} << 32), irs::SqlException);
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
    Snapshot(*log, end, {Payload('A'), Payload('B')});
    _fs->fail_reads = false;
  }
  Open();
  EXPECT_EQ(_records, (std::vector{Payload('A'), Payload('B')}));
}

TEST_F(LogTest, AppendsOfSeveralThreadsAreAllReplayedInOrder) {
  constexpr size_t kThreads = 8;
  constexpr size_t kAppends = 200;
  {
    auto log = Open();
    std::vector<std::thread> threads;
    for (size_t thread = 0; thread != kThreads; ++thread) {
      threads.emplace_back([&log, thread] {
        for (size_t i = 0; i != kAppends; ++i) {
          const auto end = log->Append(Bytes(absl::StrCat(thread, " ", i)));
          EXPECT_GE(log->Durable(), end);
        }
      });
    }
    for (auto& thread : threads) {
      thread.join();
    }
  }
  Open();
  ASSERT_EQ(_records.size(), kThreads * kAppends);
  std::array<size_t, kThreads> next{};
  for (const auto& record : _records) {
    const size_t thread = record.front() - '0';
    ASSERT_LT(thread, kThreads);
    EXPECT_EQ(record, absl::StrCat(thread, " ", next[thread]));
    ++next[thread];
  }
}

TEST_F(LogTest, ACrashAtAnyStepLosesNothingThatWasSynced) {
  const auto live = _root / "live";
  const auto crashed = _root / "crashed";
  const std::vector all{Payload('A'), Payload('B'), Half('C'),
                        Half('D'),    Payload('E'), Payload('F')};
  size_t started = 0;
  size_t synced = 0;
  size_t crashes = 0;
  bool handed_over = false;
  const auto start_over = [](duckdb::FileSystem& fs,
                             const std::filesystem::path& root) {
    Log::StartOver(fs, (root / "wal").string(),
                   Log::ReadHead(fs, (root / "snapshot").string())->number);
  };
  const auto crash = [&] {
    ++crashes;
    std::filesystem::remove_all(crashed);
    std::filesystem::copy(live, crashed,
                          std::filesystem::copy_options::recursive);
    duckdb::LocalFileSystem fs;
    if (handed_over) {
      start_over(fs, crashed);
    }
    std::vector<std::string> records;
    Log log{fs, (crashed / "wal").string(), (crashed / "snapshot").string()};
    log.Replay([&](std::span<uint8_t> payload, duckdb::StorageVersion) {
      records.emplace_back(payload.begin(), payload.end());
      return false;
    });
    ASSERT_GE(records.size(), synced);
    ASSERT_LE(records.size(), started);
    for (size_t i = 0; i != records.size(); ++i) {
      ASSERT_EQ(records[i], all[i]);
    }
  };
  WatchedFileSystem fs{crash};
  std::filesystem::create_directories(live / "wal");
  const auto dir = (live / "wal").string();
  const auto snapshot = (live / "snapshot").string();
  const auto first = [&](size_t count) {
    return Records(std::span{all}.first(count));
  };
  const auto open = [&] {
    auto log = std::make_unique<Log>(fs, dir, snapshot);
    log->Replay(
      [](std::span<uint8_t>, duckdb::StorageVersion) { return false; });
    return log;
  };
  const auto append = [&](Log& log) {
    ++started;
    log.Append(Bytes(all[started - 1]));
    synced = started;
  };

  started = 1;
  Log::Create(fs, dir, snapshot, {.server_id = UniqueId::New()}, 0, first(1));
  synced = 1;
  {
    auto log = open();
    append(*log);
    log->WriteSnapshot(log->End(), 0, {}, first(2), false);
    append(*log);
    log->PrepareNext();
    append(*log);
    log->WriteSnapshot(log->End(), 0, {}, first(4), false);
    log->DropCovered();
    append(*log);
  }
  {
    auto log = open();
    log->WriteSnapshot(log->End(), 0, {}, first(5), true);
    handed_over = true;
    log->Clear();
  }
  {
    start_over(fs, live);
    handed_over = false;
    auto log = open();
    append(*log);
  }
  crash();
  EXPECT_EQ(synced, all.size());
  EXPECT_GT(crashes, 20);
}

TEST_F(LogTest, APowerCutAfterAKillLosesNothingThatWasSynced) {
  constexpr auto kRecord = RecordBuffer::kFrameBytes + kPayload;
  constexpr auto kSpace = Log::kChunkBytes - Log::kChunkHeaderBytes;
  constexpr char kStop = 'S';
  struct Killed {};
  enum class Phase {
    Preparing,
    UntilKilled,
    UntilPowerCut,
  };
  const std::filesystem::path memory{"/dev/shm"};
  const auto root =
    std::filesystem::exists(memory) ? memory / _root.filename() : _root;
  const absl::Cleanup remove = [&] { std::filesystem::remove_all(root); };
  const auto live = root / "live";
  const auto cut = root / "cut";
  const auto open = [](duckdb::FileSystem& fs,
                       const std::filesystem::path& root,
                       std::vector<std::string>& records) {
    records.clear();
    auto log = std::make_unique<Log>(fs, (root / "wal").string(),
                                     (root / "snapshot").string());
    log->Replay([&](std::span<uint8_t> payload, duckdb::StorageVersion) {
      records.emplace_back(payload.begin(), payload.end());
      return payload.front() == kStop;
    });
    return log;
  };
  enum class RolledBack {
    None,
    BesideCommit,
    AfterCommit,
  };
  const auto run = [&](size_t space_left, RolledBack rolled_back, bool snapshot,
                       size_t steps) {
    std::vector<std::string> written;
    size_t synced = 0;
    std::optional<std::pair<size_t, size_t>> checked;
    WatchedFileSystem* watched = nullptr;
    const auto cut_power = [&] {
      const std::pair now{watched->Flushes(), synced};
      if (std::exchange(checked, now) == now) {
        return;
      }
      std::filesystem::remove_all(cut);
      watched->CopyWhatAPowerCutLeaves(live, cut);
      WatchedFileSystem disk{[] {}};
      std::vector<std::string> left;
      ASSERT_NO_THROW(open(disk, cut, left));
      ASSERT_GE(left.size(), synced);
      ASSERT_LE(left.size(), written.size());
      ASSERT_TRUE(std::equal(left.begin(), left.end(), written.begin()));
    };
    auto phase = Phase::Preparing;
    WatchedFileSystem fs{[&] {
      if (phase == Phase::UntilKilled && steps-- == 0) {
        throw Killed{};
      }
      if (phase == Phase::UntilPowerCut) {
        cut_power();
      }
    }};
    watched = &fs;
    const auto start = [&] {
      std::vector<std::string> read;
      auto log = open(fs, live, read);
      EXPECT_GE(read.size(), synced);
      EXPECT_LE(read.size(), written.size());
      EXPECT_TRUE(std::equal(read.begin(), read.end(), written.begin()));
      written = std::move(read);
      const bool stopped = !written.empty() && written.back().front() == kStop;
      synced = written.size() - (stopped ? 1 : 0);
      return log;
    };
    std::filesystem::remove_all(live);
    std::filesystem::create_directories(live);
    Log::Create(fs, (live / "wal").string(), (live / "snapshot").string(),
                {.server_id = UniqueId::New()}, 0, {});
    {
      const auto log = start();
      log->Append(Bytes(
        std::string(kSpace - space_left - RecordBuffer::kFrameBytes, '\0')));
      log->WriteSnapshot(log->End(), 0, {}, {}, false);
    }
    bool killed = false;
    phase = Phase::UntilKilled;
    try {
      const auto log = start();
      const auto reserve = [&](char fill) {
        written.push_back(Payload(fill));
        return log->Reserve(kPayload);
      };
      const auto write = [&](const Log::Range& range, char fill) {
        auto record = Bytes(Payload(fill));
        log->Write(range, record);
      };
      const auto commit = reserve('A');
      std::optional<Log::Range> other;
      if (rolled_back == RolledBack::BesideCommit) {
        other = reserve('R');
      }
      write(commit, 'A');
      log->Sync(commit.end);
      synced = 1;
      if (rolled_back == RolledBack::AfterCommit) {
        other = reserve('R');
      }
      if (snapshot) {
        Snapshot(*log, commit.end, {Payload('A')});
        log->DropCovered();
        log->PrepareNext();
      }
      if (other) {
        write(*other, 'R');
      }
      written.push_back(Payload(kStop));
      log->Close(Bytes(written.back()));
      synced = written.size();
    } catch (const Killed&) {
      killed = true;
    }
    phase = Phase::UntilPowerCut;
    cut_power();
    {
      const auto log = start();
      cut_power();
      written.push_back(Payload('B'));
      log->Append(Bytes(written.back()));
      synced = written.size();
      cut_power();
      Snapshot(*log, log->End(), written);
      log->DropCovered();
      cut_power();
    }
    const auto needed = Log::ReadHead(fs, (live / "snapshot").string());
    for (const auto& file : std::filesystem::directory_iterator{live / "wal"}) {
      EXPECT_GE(file.path().filename().string(),
                Log::ChunkName(needed->number));
    }
    return killed;
  };
  constexpr std::pair<bool, RolledBack> kLives[] = {
    {false, RolledBack::None},       {false, RolledBack::AfterCommit},
    {true, RolledBack::None},        {true, RolledBack::BesideCommit},
    {true, RolledBack::AfterCommit},
  };
  for (const auto& [snapshot, rolled_back] : kLives) {
    for (size_t fits = 0; fits != (snapshot ? 3 : 4); ++fits) {
      for (size_t steps = 0;; ++steps) {
        SCOPED_TRACE(absl::StrCat(
          snapshot ? "with" : "without", " a snapshot, a rolled back record ",
          rolled_back == RolledBack::None           ? "is missing, "
          : rolled_back == RolledBack::BesideCommit ? "beside the commit, "
                                                    : "after the commit, ",
          fits, " records fit into the first file, killed after ", steps,
          " steps"));
        if (!run(fits * kRecord, rolled_back, snapshot, steps)) {
          break;
        }
      }
    }
  }
}

TEST(RecordBufferTest, AVisitSpansThePiecesOfTheBuffer) {
  std::string payload(size_t{4} << 20, '\0');
  for (size_t i = 0; i != payload.size(); ++i) {
    payload[i] = static_cast<char>(i * 7);
  }
  const auto record = Bytes(payload);
  EXPECT_EQ(record.PayloadBytes(), payload.size());
  std::string copy;
  size_t pieces = 0;
  record.ForEachPayload([&](std::span<const uint8_t> piece) {
    copy.append(piece.begin(), piece.end());
    ++pieces;
  });
  EXPECT_EQ(copy, payload);
  EXPECT_GT(pieces, 1);
}

}  // namespace
}  // namespace sdb::catalog
