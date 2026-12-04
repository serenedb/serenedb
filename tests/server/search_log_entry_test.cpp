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

#include <algorithm>
#include <array>
#include <cstdint>
#include <duckdb.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/utils/compression.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "catalog/log.h"
#include "search/log_entry.h"
#include "search/store_commit.h"
#include "search/store_replay.h"
#include "server/utils/frame_stream.h"
#include "storage_versions.h"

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
    std::make_shared<std::vector<duckdb::unique_ptr<duckdb::DataChunk>>>();
  for (size_t at = 0; at < count; at += kChunkRows) {
    const auto size = std::min(kChunkRows, count - at);
    auto& chunk = *chunks->emplace_back(duckdb::make_uniq<duckdb::DataChunk>());
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                     {duckdb::LogicalType::BIGINT, PayloadType(run)}, size);
    Fill(chunk.data[0], chunk.data[1], run, size, random);
    chunk.SetCardinality(size);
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

  duckdb::DuckDB db{nullptr};
  duckdb::Connection connection{db};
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
      object, stream, sdb::catalog::BuildVersions().written, NoForkSource);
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

  duckdb::DuckDB db{nullptr};
  duckdb::Connection connection{db};
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::ReplayStoreDelta(*connection.context, {}, object, stream,
                                sdb::catalog::BuildVersions().written,
                                NoForkSource);
  object.End();
  EXPECT_EQ(stream.GetPosition(), record.size());
}

constexpr auto kThisBuild = duckdb::StorageVersion::INVALID;

StoreDelta Added(duckdb::StorageVersion columns, duckdb::StorageVersion index) {
  StoreDelta delta;
  auto& added = delta.add.emplace_back();
  added.files = {.columns = 1,
                 .index = 2,
                 .columns_version = columns,
                 .index_version = index,
                 .kinds = irs::kColFile | irs::kIdxFile};
  added.files.sizes[irs::KindIndex(irs::kColFile)] = {.file = 100,
                                                      .footer = 10};
  added.files.sizes[irs::KindIndex(irs::kIdxFile)] = {.file = 200,
                                                      .footer = 20};
  added.rows = 5;
  return delta;
}

std::optional<irs::SegmentFiles> Replayed(std::string record,
                                          duckdb::StorageVersion file) {
  duckdb::DuckDB db{nullptr};
  duckdb::Connection connection{db};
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
  return replay.Segments().begin()->second.logged.files;
}

std::string Refusal(std::string record, duckdb::StorageVersion file) {
  try {
    Replayed(std::move(record), file);
  } catch (const irs::SqlException& e) {
    return e.what();
  }
  return {};
}

TEST(SearchLogEntry, APartRecordsItsVersionOnlyWhenItDiffersFromItsFile) {
  const sdb::test::FakeBuild build{2, 1, 2};
  const auto v1 = sdb::test::SdbVersion(1);
  const auto v2 = sdb::test::SdbVersion(2);
  const auto implicit = Record(Added(kThisBuild, kThisBuild));
  EXPECT_EQ(implicit, Record(Added(v2, v2)));
  EXPECT_LT(implicit.size(), Record(Added(v1, v2)).size());
  EXPECT_LT(implicit.size(), Record(Added(v2, v1)).size());
  EXPECT_LT(Record(Added(v1, v2)).size(), Record(Added(v1, v1)).size());
}

TEST(SearchLogEntry, APartWithoutAVersionHasTheVersionOfItsFile) {
  const auto v1 = sdb::test::SdbVersion(1);
  std::string record;
  {
    const sdb::test::FakeBuild old{1, 1, 1};
    record = Record(Added(kThisBuild, kThisBuild));
  }
  const sdb::test::FakeBuild next{2, 1, 2};
  const auto files = Replayed(record, v1);
  ASSERT_TRUE(files);
  EXPECT_EQ(files->columns_version, v1);
  EXPECT_EQ(files->index_version, v1);
}

TEST(SearchLogEntry, APartKeepsItsVersionWhenANewerBuildRecordsItAgain) {
  const auto v1 = sdb::test::SdbVersion(1);
  const auto v2 = sdb::test::SdbVersion(2);
  std::string record;
  {
    const sdb::test::FakeBuild old{1, 1, 1};
    record = Record(Added(kThisBuild, kThisBuild));
  }
  std::string again;
  {
    const sdb::test::FakeBuild next{2, 1, 2};
    const auto files = Replayed(record, v1);
    ASSERT_TRUE(files);
    StoreDelta delta;
    delta.add.push_back({.files = *files, .rows = 5});
    delta.add.front().files.index = 3;
    delta.add.front().files.index_version = kThisBuild;
    again = Record(delta);
    const auto read = Replayed(again, v2);
    ASSERT_TRUE(read);
    EXPECT_EQ(read->columns_version, v1);
    EXPECT_EQ(read->index_version, v2);
  }
  {
    const sdb::test::FakeBuild newer{2, 2, 2};
    const auto refusal = Refusal(again, v2);
    EXPECT_NE(refusal.find("the column part of segment 0000000000000001 has "
                           "storage version"),
              std::string::npos)
      << refusal;
  }
}

TEST(SearchLogEntry, APartIsReadAcrossBuilds) {
  for (const auto& c : sdb::test::kVersionCases) {
    for (const bool column : {true, false}) {
      SCOPED_TRACE(
        absl::StrCat(c.name, column ? ", column part" : ", index part"));
      const auto data = sdb::test::SdbVersion(c.data);
      const auto readable = sdb::test::SdbVersion(c.newest);
      std::string record;
      {
        const sdb::test::FakeBuild writer{c.data, c.data, c.data};
        record = Record(column ? Added(kThisBuild, readable)
                               : Added(readable, kThisBuild));
      }
      const sdb::test::FakeBuild reader{c.written, c.oldest, c.newest};
      if (!c.reads) {
        const auto refusal = Refusal(record, data);
        EXPECT_NE(refusal.find(absl::StrCat(
                    column ? "the column part of segment 0000000000000001"
                           : "the index part of segment 0000000000000002",
                    " has storage version")),
                  std::string::npos)
          << refusal;
        continue;
      }
      const auto files = Replayed(record, data);
      ASSERT_TRUE(files);
      EXPECT_EQ(column ? files->columns_version : files->index_version, data);
      EXPECT_EQ(column ? files->index_version : files->columns_version,
                readable);
    }
  }
}

TEST(SearchLogEntry, AReplayWithoutATableChecksNoPart) {
  std::string record;
  {
    const sdb::test::FakeBuild old{1, 1, 1};
    record = Record(Added(kThisBuild, kThisBuild));
  }
  const sdb::test::FakeBuild newer{2, 2, 2};
  duckdb::DuckDB db{nullptr};
  duckdb::Connection connection{db};
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::ReplayStoreDelta(*connection.context, {}, object, stream,
                                sdb::test::SdbVersion(1), NoForkSource);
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
  duckdb::DuckDB db{nullptr};
  duckdb::Connection connection{db};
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
    object, stream, sdb::catalog::BuildVersions().written, fork_source);
  object.End();
}

sdb::search::StoreReplay ReplayRecord(std::string record,
                                      sdb::search::ForkSource fork_source) {
  sdb::search::StoreReplay replay;
  ReplayInto(replay, std::move(record), fork_source);
  return replay;
}

TEST(SearchLogEntry, ASegmentRecordsInheritedOnlyWhenItIs) {
  const auto own = Added(kThisBuild, kThisBuild);
  auto inherited = Added(kThisBuild, kThisBuild);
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
    ReplayRecord(Record(Added(kThisBuild, kThisBuild)), NoForkSource);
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
  EXPECT_EQ(forked.files.columns, 1);
  EXPECT_EQ(forked.rows, 5);
  EXPECT_FALSE(source.Segments().begin()->second.logged.inherited);
}

TEST(SearchLogEntry, AForkOfAMarkedVersionReplaysThatVersion) {
  constexpr uint64_t kTable = 42;
  sdb::search::StoreReplay source;
  auto marked = Added(kThisBuild, kThisBuild);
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
