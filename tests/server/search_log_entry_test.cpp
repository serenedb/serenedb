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

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/compression.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/log.h"
#include "search/log_entry.h"
#include "search/store_commit.h"
#include "search/store_replay.h"
#include "server/utils/frame_stream.h"
#include "storage_versions.hpp"

namespace {

using sdb::search::LoggedRows;
using sdb::search::SegmentDelta;
using sdb::search::StoreDelta;

constexpr uint32_t kFrame = 256;
constexpr size_t kNoise = std::numeric_limits<size_t>::max();

duckdb::LogicalType PayloadType(size_t run) {
  return run == kNoise ? duckdb::LogicalType::BIGINT
                       : duckdb::LogicalType::BLOB;
}

void Fill(duckdb::Vector& ids, duckdb::Vector& payloads, size_t run,
          size_t count, std::mt19937_64& random) {
  auto* id = duckdb::FlatVector::GetDataMutable<int64_t>(ids);
  if (run == kNoise) {
    auto* payload = duckdb::FlatVector::GetDataMutable<int64_t>(payloads);
    for (size_t i = 0; i != count; ++i) {
      id[i] = static_cast<int64_t>(random());
      payload[i] = static_cast<int64_t>(random());
    }
  } else {
    auto* payload =
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(payloads);
    const std::string bytes(run, 'a');
    for (size_t i = 0; i != count; ++i) {
      id[i] = static_cast<int64_t>(i);
      payload[i] = duckdb::StringVector::AddStringOrBlob(payloads, bytes.data(),
                                                         bytes.size());
    }
  }
  duckdb::FlatVector::SetSize(ids, count);
  duckdb::FlatVector::SetSize(payloads, count);
}

LoggedRows Rows(size_t run, size_t count, std::mt19937_64& random) {
  constexpr size_t kChunkRows = 100;
  auto chunks =
    std::make_shared<std::vector<std::unique_ptr<duckdb::DataChunk>>>();
  for (size_t at = 0; at < count; at += kChunkRows) {
    const auto size = std::min(kChunkRows, count - at);
    auto& chunk = *chunks->emplace_back(std::make_unique<duckdb::DataChunk>());
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                     {duckdb::LogicalType::BIGINT, PayloadType(run)}, size);
    Fill(chunk.data[0], chunk.data[1], run, size, random);
    chunk.SetCardinalityUnsafe(size);
  }
  LoggedRows rows{.first = 7, .columns = {1, 2}, .chunks = chunks->size()};
  rows.scan = [chunks](sdb::search::ChunkVisit visit) {
    for (const auto& chunk : *chunks) {
      visit(*chunk);
    }
  };
  return rows;
}

SegmentDelta Patches(size_t run, size_t count, std::mt19937_64& random) {
  std::vector<uint64_t> rows(count);
  for (size_t i = 0; i != count; ++i) {
    rows[i] = i * 2;
  }
  duckdb::Vector ids{duckdb::LogicalType::BIGINT, count};
  duckdb::Vector payloads{PayloadType(run), count};
  Fill(ids, payloads, run, count, random);
  SegmentDelta unit{.segment = 3};
  for (const auto* values : {&ids, &payloads}) {
    irs::ColumnPatch::Builder builder{values->GetType()};
    builder.Add(rows, *values);
    unit.patches.push_back(
      {.field = static_cast<irs::field_id>(unit.patches.size() + 1),
       .patch = std::move(builder).Finish()});
  }
  return unit;
}

enum class Blobs : uint8_t {
  Rows,
  Patches,
  All,
};

StoreDelta Delta(size_t run, size_t rows, Blobs blobs = Blobs::All) {
  std::mt19937_64 random{rows};
  StoreDelta delta;
  if (blobs != Blobs::Patches) {
    delta.rows.push_back(Rows(run, rows, random));
  }
  if (blobs != Blobs::Rows) {
    delta.segments.push_back(Patches(run, rows, random));
  }
  return delta;
}

std::string Record(const StoreDelta& delta) {
  sdb::catalog::RecordBuffer out;
  duckdb::BinarySerializer object{out};
  object.Begin();
  sdb::search::WriteStoreDelta(object, out, delta);
  object.End();
  std::string record;
  out.ForEachPayload([&](std::span<const uint8_t> part) {
    record.append(reinterpret_cast<const char*>(part.data()), part.size());
  });
  return record;
}

std::string PackedRecord(StoreDelta& delta) {
  sdb::search::PackDelta(delta, kFrame, irs::Serial);
  return Record(delta);
}

sdb::search::StoreReplay* NoForkSource(uint64_t, uint64_t) { return nullptr; }

TEST(SearchLogEntry, BlobsThatDoNotPayAreWrittenFromTheirStagedBytes) {
  for (const size_t rows : {size_t{1}, size_t{3}, size_t{600}}) {
    const auto plain = Delta(kNoise, rows);
    auto staged = Delta(kNoise, rows);
    const auto record = PackedRecord(staged);
    const auto& chunks = staged.rows.front();
    EXPECT_FALSE(chunks.scan);
    ASSERT_TRUE(chunks.staged.slots);
    EXPECT_TRUE(irs::compression::IsPlain(chunks.staged));
    const auto& values = staged.segments.front().staged;
    ASSERT_EQ(values.size(), 2u);
    for (const auto& value : values) {
      ASSERT_TRUE(value);
      ASSERT_TRUE(value->slots);
      EXPECT_TRUE(irs::compression::IsPlain(*value));
    }
    EXPECT_EQ(record, Record(plain)) << rows;
    if (rows == 600) {
      EXPECT_GT(chunks.staged.frames.raw_bytes, uint64_t{kFrame} * 32);
      EXPECT_GT(values[1]->frames.raw_bytes, uint64_t{kFrame} * 16);
    }
  }
}

TEST(SearchLogEntry, BlobsThatPayArePacked) {
  constexpr size_t kRows = 250;
  constexpr size_t kRun = 60;
  const auto plain = Delta(kRun, kRows);
  auto packed = Delta(kRun, kRows);
  const auto record = PackedRecord(packed);
  EXPECT_FALSE(packed.rows.front().scan);
  EXPECT_FALSE(irs::compression::IsPlain(packed.rows.front().staged));
  for (const auto& value : packed.segments.front().staged) {
    ASSERT_TRUE(value);
    EXPECT_FALSE(irs::compression::IsPlain(*value));
  }
  EXPECT_LT(record.size() * 2, Record(plain).size());
}

TEST(SearchLogEntry, ReplayRefusesPackedRowsLongerThanTheirChunks) {
  std::mt19937_64 random{1};
  auto rows = Rows(60, 250, random);
  sdb::message::FrameStream raw{kFrame};
  {
    duckdb::BinarySerializer serializer{raw};
    serializer.OnListBegin(rows.chunks);
    rows.scan([&](duckdb::DataChunk& chunk) {
      serializer.OnObjectBegin();
      chunk.Serialize(serializer);
      serializer.OnObjectEnd();
    });
    serializer.OnListEnd();
  }
  constexpr std::array<uint8_t, 4> kTail{1, 2, 3, 4};
  raw.WriteData(kTail.data(), kTail.size());
  rows.staged = std::move(irs::compression::Compress(
                            irs::compression::kZstd1, kFrame, 1,
                            [&](size_t, irs::compression::FrameVisitor visit) {
                              raw.ForEachFrame(visit);
                            })
                            .front());
  rows.scan = nullptr;
  ASSERT_FALSE(irs::compression::IsPlain(rows.staged));
  StoreDelta delta;
  delta.rows.push_back(std::move(rows));
  auto record = Record(delta);

  duckdb::Connection connection{irs::Runtime::Get().Db()};
  auto& context = *connection.context;
  sdb::search::StoreReplay replay;
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  try {
    sdb::search::ReplayStoreDelta(
      context,
      {.replay = &replay,
       .catalog = &duckdb::Catalog::GetSystemCatalog(context)},
      object, stream, irs::BuildVersions().written, NoForkSource);
    ADD_FAILURE() << "replayed packed rows with bytes after their chunks";
  } catch (const irs::SqlException& e) {
    EXPECT_STREQ(e.what(), "search WAL: rows longer than their chunks");
  }
}

TEST(SearchLogEntry, AReplayWithoutATableSkipsPackedRecords) {
  auto delta = Delta(60, 250);
  sdb::search::PackDelta(delta, kFrame, irs::Serial);
  ASSERT_FALSE(irs::compression::IsPlain(delta.rows.front().staged));
  for (const auto& value : delta.segments.front().staged) {
    ASSERT_FALSE(irs::compression::IsPlain(*value));
  }
  auto record = Record(delta);

  duckdb::Connection connection{irs::Runtime::Get().Db()};
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::ReplayStoreDelta(*connection.context, {}, object, stream,
                                irs::BuildVersions().written, NoForkSource);
  object.End();
  EXPECT_EQ(stream.GetPosition(), record.size());
}

constexpr uint64_t kSegment = 7;

StoreDelta Added(duckdb::StorageVersion version) {
  StoreDelta delta;
  auto& added = delta.add.emplace_back().entry;
  added.files.id = kSegment;
  added.files.Add(irs::kSegFile, kSegment, 50, {});
  added.files.Add(irs::kColFile, 3, 100, "\"column-tag\"");
  added.files.Add(irs::kIdxFile, kSegment, 200, {});
  added.rows = 5;
  added.version = version;
  return delta;
}

std::optional<irs::SegmentEntry> Replayed(std::string record,
                                          duckdb::StorageVersion file) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  auto& context = *connection.context;
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::StoreReplay replay;
  sdb::search::ReplayStoreDelta(
    context,
    {.replay = &replay, .catalog = &duckdb::Catalog::GetSystemCatalog(context)},
    object, stream, file, NoForkSource);
  object.End();
  if (replay.Segments().empty()) {
    return std::nullopt;
  }
  return replay.Segments().begin()->second.logged.entry;
}

std::string Refusal(std::string record, duckdb::StorageVersion file) {
  try {
    Replayed(std::move(record), file);
  } catch (const irs::SqlException& e) {
    return e.what();
  }
  return {};
}

std::string AddRecord(uint64_t kinds, std::span<const uint64_t> sizes) {
  sdb::catalog::RecordBuffer out;
  duckdb::BinarySerializer object{out};
  object.Begin();
  object.WriteList(
    102, "add", 1, [&](duckdb::BinarySerializer::List& list, duckdb::idx_t) {
      list.WriteObject([&](duckdb::BinarySerializer& segment) {
        segment.WriteProperty<uint64_t>(101, "id", kSegment);
        segment.WriteProperty<uint32_t>(102, "rows", 5);
        segment.WriteProperty<uint64_t>(103, "kinds", kinds);
        segment.WriteList(
          104, "files", sizes.size(),
          [&](duckdb::BinarySerializer::List& listed, duckdb::idx_t i) {
            listed.WriteObject([&](duckdb::BinarySerializer& file) {
              file.WriteProperty<uint64_t>(101, "size", sizes[i]);
            });
          });
      });
    });
  object.End();
  std::string record;
  out.ForEachPayload([&](std::span<const uint8_t> part) {
    record.append(reinterpret_cast<const char*>(part.data()), part.size());
  });
  return record;
}

TEST(SearchLogEntry, AnAddedSegmentRecordsItsFiles) {
  const auto written = irs::BuildVersions().written;
  const auto delta = Added(written);
  const auto logged = Replayed(Record(delta), written);
  ASSERT_TRUE(logged);
  EXPECT_EQ(delta.add.front().entry.files, logged->files);
  EXPECT_EQ(5, logged->rows);
  EXPECT_EQ(written, logged->version);
}

TEST(SearchLogEntry, AFileRecordsItsIdOnlyWhenItDiffersFromItsSegment) {
  const auto written = irs::BuildVersions().written;
  auto own = Added(written);
  auto& files = own.add.front().entry.files;
  files.ids[irs::KindIndex(irs::kColFile)] = kSegment;
  EXPECT_LT(Record(own).size(), Record(Added(written)).size());
  const auto logged = Replayed(Record(own), written);
  ASSERT_TRUE(logged);
  EXPECT_EQ(files, logged->files);
}

TEST(SearchLogEntry, ReplayRefusesADamagedFileList) {
  const auto written = irs::BuildVersions().written;
  constexpr uint64_t kSegCol = irs::kSegFile | irs::kColFile;
  const uint64_t sizes[] = {50, 100};
  const auto logged = Replayed(AddRecord(kSegCol, sizes), written);
  ASSERT_TRUE(logged);
  EXPECT_EQ(kSegCol, logged->files.kinds);
  EXPECT_EQ(kSegment, logged->files.Id(irs::kColFile));
  EXPECT_EQ(50, logged->files.Size(irs::kSegFile));
  EXPECT_EQ(100, logged->files.Size(irs::kColFile));

  struct Damaged {
    uint64_t kinds = 0;
    std::vector<uint64_t> sizes;
    std::string_view error;
  };
  const Damaged damaged[] = {
    {irs::kColFile, {100}, "search WAL: a segment without its segment file"},
    {kSegCol, {50, 0}, "search WAL: an empty segment file"},
    {kSegCol, {50}, "search WAL: a file list that does not match its kinds 3"},
    {irs::kSegFile,
     {50, 100},
     "search WAL: a file list that does not match its kinds 1"},
    {irs::kSegFile | (1 << irs::kFileKinds),
     {50, 1},
     "search WAL: segment file kinds 129"},
    {irs::kSegFile | (uint64_t{1} << 40),
     {50, 1},
     "search WAL: segment file kinds 1099511627777"},
  };
  for (const auto& [kinds, listed, expected] : damaged) {
    EXPECT_EQ(expected, Refusal(AddRecord(kinds, listed), written));
  }
}

TEST(SearchLogEntry, ASegmentRecordsItsVersionOnlyWhenItDiffersFromTheBuild) {
  const tests::FakeBuild build{2, 1, 2};
  const auto implicit = Record(Added(tests::SdbVersion(2)));
  EXPECT_LT(implicit.size(), Record(Added(tests::SdbVersion(1))).size());
}

TEST(SearchLogEntry, ASegmentWithoutAVersionHasTheVersionOfItsFile) {
  const auto v1 = tests::SdbVersion(1);
  std::string record;
  {
    const tests::FakeBuild old{1, 1, 1};
    record = Record(Added(v1));
  }
  const tests::FakeBuild next{2, 1, 2};
  const auto logged = Replayed(record, v1);
  ASSERT_TRUE(logged);
  EXPECT_EQ(v1, logged->version);
}

TEST(SearchLogEntry, ASegmentKeepsItsVersionWhenANewerBuildRecordsItAgain) {
  const auto v1 = tests::SdbVersion(1);
  const auto v2 = tests::SdbVersion(2);
  std::string record;
  {
    const tests::FakeBuild old{1, 1, 1};
    record = Record(Added(v1));
  }
  const tests::FakeBuild next{2, 1, 2};
  const auto logged = Replayed(record, v1);
  ASSERT_TRUE(logged);
  StoreDelta delta;
  delta.add.push_back({.entry = *logged});
  const auto again = Replayed(Record(delta), v2);
  ASSERT_TRUE(again);
  EXPECT_EQ(v1, again->version);
}

TEST(SearchLogEntry, ASegmentIsReadAcrossBuilds) {
  for (const auto& c : tests::kVersionCases) {
    SCOPED_TRACE(c.name);
    const auto data = tests::SdbVersion(c.data);
    std::string record;
    {
      const tests::FakeBuild writer{c.data, c.data, c.data};
      record = Record(Added(data));
    }
    const tests::FakeBuild reader{c.written, c.oldest, c.newest};
    if (!c.reads) {
      const auto refusal = Refusal(record, data);
      EXPECT_NE(refusal.find("segment 0000000000000007 has storage version"),
                std::string::npos)
        << refusal;
      continue;
    }
    const auto logged = Replayed(record, data);
    ASSERT_TRUE(logged);
    EXPECT_EQ(data, logged->version);
  }
}

TEST(SearchLogEntry, AReplayWithoutATableChecksNoSegment) {
  std::string record;
  {
    const tests::FakeBuild old{1, 1, 1};
    record = Record(Added(tests::SdbVersion(1)));
  }
  const tests::FakeBuild newer{2, 2, 2};
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::ReplayStoreDelta(*connection.context, {}, object, stream,
                                tests::SdbVersion(1), NoForkSource);
  object.End();
  EXPECT_EQ(stream.GetPosition(), record.size());
}

TEST(SearchLogEntry, APackedRecordIsNeverLargerThanThePlainOne) {
  for (const auto blobs : {Blobs::Rows, Blobs::Patches}) {
    for (const size_t rows : {size_t{1}, size_t{2}, size_t{5}}) {
      for (size_t run = 0; run != 160; ++run) {
        const auto plain = Delta(run, rows, blobs);
        auto packed = Delta(run, rows, blobs);
        EXPECT_LE(PackedRecord(packed).size(), Record(plain).size())
          << (blobs == Blobs::Rows ? "rows: " : "patches: ") << rows
          << " rows of " << run << " bytes";
      }
    }
  }
}

void ReplayInto(sdb::search::StoreReplay& replay, std::string record,
                sdb::search::ForkSource fork_source, uint64_t table = 0) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  auto& context = *connection.context;
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::ReplayStoreDelta(
    context,
    {.catalog_id = 1,
     .table_id = table,
     .replay = &replay,
     .catalog = &duckdb::Catalog::GetSystemCatalog(context)},
    object, stream, irs::BuildVersions().written, fork_source);
  object.End();
}

sdb::search::StoreReplay ReplayRecord(std::string record,
                                      sdb::search::ForkSource fork_source) {
  sdb::search::StoreReplay replay;
  ReplayInto(replay, std::move(record), fork_source);
  return replay;
}

TEST(SearchLogEntry, ASegmentRecordsInheritedOnlyWhenItIs) {
  const auto own = Added(irs::BuildVersions().written);
  auto inherited = Added(irs::BuildVersions().written);
  inherited.add.front().inherited = true;
  EXPECT_LT(Record(own).size(), Record(inherited).size());
  EXPECT_FALSE(ReplayRecord(Record(own), NoForkSource)
                 .Segments()
                 .begin()
                 ->second.logged.inherited);
  EXPECT_TRUE(ReplayRecord(Record(inherited), NoForkSource)
                .Segments()
                .begin()
                ->second.logged.inherited);
}

TEST(SearchLogEntry, AForkReplaysItsSourceAsInherited) {
  auto source =
    ReplayRecord(Record(Added(irs::BuildVersions().written)), NoForkSource);
  StoreDelta fork;
  fork.fork_catalog = 7;
  fork.fork_table = 42;
  uint64_t asked_catalog = 0;
  uint64_t asked_table = 0;
  auto target =
    ReplayRecord(Record(fork), [&](uint64_t catalog, uint64_t table) {
      asked_catalog = catalog;
      asked_table = table;
      return &source;
    });
  EXPECT_EQ(asked_catalog, 7);
  EXPECT_EQ(asked_table, 42);
  ASSERT_EQ(target.Segments().size(), 1);
  const auto& forked = target.Segments().begin()->second.logged;
  EXPECT_TRUE(forked.inherited);
  EXPECT_EQ(forked.entry.files.id, kSegment);
  EXPECT_EQ(forked.entry.rows, 5);
  EXPECT_FALSE(source.Segments().begin()->second.logged.inherited);
}

TEST(SearchLogEntry, AForkOfAMarkedVersionReplaysThatVersion) {
  constexpr uint64_t kTable = 42;
  sdb::search::StoreReplay source;
  auto marked = Added(irs::BuildVersions().written);
  marked.version = 3;
  ReplayInto(source, Record(marked), NoForkSource, kTable);
  const auto version = source.Version(3);
  ASSERT_TRUE(version);
  EXPECT_EQ(version->catalog, 1);
  EXPECT_EQ(version->table, kTable);

  StoreDelta dropped;
  dropped.drop.push_back(source.Segments().begin()->first);
  ReplayInto(source, Record(dropped), NoForkSource, kTable);
  ASSERT_TRUE(source.Segments().empty());

  const StoreDelta fork{
    .fork_catalog = 1,
    .fork_table = kTable,
    .fork_version = 3,
  };
  auto target =
    ReplayRecord(Record(fork), [&](uint64_t, uint64_t) { return &source; });
  EXPECT_EQ(target.Origin(), version);
  ASSERT_EQ(target.Segments().size(), 1);
  EXPECT_TRUE(target.Segments().begin()->second.logged.inherited);
}

}  // namespace
