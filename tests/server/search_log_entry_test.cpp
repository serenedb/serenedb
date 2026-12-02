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
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <duckdb.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/formats/column/hot_column_reader.hpp>
#include <iresearch/formats/column/segment_columns.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/store/storage.hpp>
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
#include "search/column_rows.h"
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
      context, &replay, &duckdb::Catalog::GetSystemCatalog(context), object,
      stream, sdb::catalog::BuildVersions().written);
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
  sdb::search::ReplayStoreDelta(*connection.context, nullptr, nullptr, object,
                                stream, sdb::catalog::BuildVersions().written);
  object.End();
  EXPECT_EQ(stream.GetPosition(), record.size());
}

struct SourceColumn {
  irs::field_id id = 0;
  duckdb::LogicalType type;
  duckdb::Value (*value_of)(uint64_t row) = nullptr;
};

duckdb::Value IdOf(uint64_t row) {
  return row == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                  : duckdb::Value::BIGINT(static_cast<int64_t>(row * 3));
}

duckdb::Value TextOf(uint64_t row) {
  return row >= STANDARD_VECTOR_SIZE && row < 2 * STANDARD_VECTOR_SIZE
           ? duckdb::Value{duckdb::LogicalType::VARCHAR}
           : duckdb::Value{absl::StrCat("the text of the row number ", row)};
}

duckdb::Value ListOf(uint64_t row) {
  return duckdb::Value::LIST(
    duckdb::LogicalType::BIGINT,
    {duckdb::Value::BIGINT(static_cast<int64_t>(row)),
     duckdb::Value::BIGINT(static_cast<int64_t>(row + 1))});
}

const std::vector<SourceColumn>& FlatColumns() {
  static const std::vector<SourceColumn> kColumns{
    {.id = 1, .type = duckdb::LogicalType::BIGINT, .value_of = &IdOf},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .value_of = &TextOf},
  };
  return kColumns;
}

struct EncodedSource {
  EncodedSource(duckdb::DatabaseInstance& db, uint64_t rows,
                std::span<const SourceColumn> columns = FlatColumns()) {
    irs::FileTracker tracker{fs, "memory://source", "source"};
    irs::ColWriter writer{db, tracker};
    for (const auto& column : columns) {
      auto& out = writer.OpenColumn(column.id, column.type);
      for (uint64_t at = 0; at < rows;) {
        const auto take =
          std::min<duckdb::idx_t>(rows - at, STANDARD_VECTOR_SIZE);
        duckdb::Vector values{column.type, STANDARD_VECTOR_SIZE};
        for (duckdb::idx_t k = 0; k != take; ++k) {
          values.SetValue(k, column.value_of(at + k));
        }
        duckdb::FlatVector::SetSize(values, take);
        out.Append(values, take);
        at += take;
      }
    }
    writer.Commit(rows);
    file = writer.TakeReader();
  }

  sdb::search::ColumnRows Copy(uint64_t rows) const {
    return sdb::search::CopyColumnRows(*file, file->Columns(), rows);
  }

  duckdb::MemoryFileSystem fs;
  std::shared_ptr<const irs::SegmentColumns> file;
};

LoggedRows Encoded(const EncodedSource& source, uint64_t rows) {
  LoggedRows logged{
    .first = 7, .columns = {1, 2}, .encoded = source.Copy(rows)};
  EXPECT_EQ(logged.encoded.rows, rows);
  return logged;
}

std::string EncodedRecord(LoggedRows rows) {
  StoreDelta delta;
  delta.rows.push_back(std::move(rows));
  return PackedRecord(delta);
}

std::string EncodedRefusal(duckdb::ClientContext& context, std::string record) {
  sdb::search::StoreReplay replay;
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  try {
    sdb::search::ReplayStoreDelta(
      context, &replay, &duckdb::Catalog::GetSystemCatalog(context), object,
      stream, sdb::catalog::BuildVersions().written);
  } catch (const irs::SqlException& e) {
    return e.what();
  }
  return {};
}

TEST(SearchLogEntry, EncodedRowsAreReadBackAVectorAtATime) {
  for (const uint64_t rows :
       {uint64_t{1}, uint64_t{STANDARD_VECTOR_SIZE},
        uint64_t{STANDARD_VECTOR_SIZE} + 1, uint64_t{5000}}) {
    SCOPED_TRACE(rows);
    duckdb::DuckDB db{nullptr};
    duckdb::Connection connection{db};
    auto& context = *connection.context;
    const EncodedSource source{*db.instance, rows};
    StoreDelta delta;
    delta.rows.push_back(Encoded(source, rows));
    auto record = PackedRecord(delta);
    const auto& logged = delta.rows.front();
    EXPECT_FALSE(logged.encoded.file);
    ASSERT_TRUE(logged.staged.slots);
    EXPECT_FALSE(irs::compression::IsPlain(logged.staged));

    sdb::search::StoreReplay replay;
    duckdb::MemoryStream stream{
      reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
    duckdb::BinaryDeserializer object{stream};
    object.Begin();
    sdb::search::ReplayStoreDelta(
      context, &replay, &duckdb::Catalog::GetSystemCatalog(context), object,
      stream, sdb::catalog::BuildVersions().written);
    object.End();
    EXPECT_EQ(stream.GetPosition(), record.size());
    absl::c_fill(record, '\0');
    EXPECT_EQ(replay.MemoryEnd(), 7 + rows);

    auto& pieces = replay.Cut();
    ASSERT_EQ(pieces.size(), 1u);
    const auto chunks = replay.Chunks(pieces.front());
    ASSERT_EQ(chunks.size(),
              (rows + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE);
    const auto& file = *chunks.front().encoded;
    sdb::search::RowsScan scan{file, {file.Column(1), file.Column(2)}};
    for (size_t i = chunks.size(); i-- != 0;) {
      const auto& chunk = chunks[i];
      const auto offset = i * uint64_t{STANDARD_VECTOR_SIZE};
      EXPECT_EQ(chunk.first, 7 + offset);
      EXPECT_EQ(chunk.size,
                std::min<uint64_t>(rows - offset, STANDARD_VECTOR_SIZE));
      EXPECT_FALSE(chunk.rows);
      EXPECT_EQ(chunk.encoded.get(), &file);
      EXPECT_EQ(chunk.offset, offset);
      EXPECT_EQ(*chunk.columns, (std::vector<sdb::connector::ColumnId>{1, 2}));
      auto& decoded =
        scan.Scan(chunk.offset, static_cast<duckdb::idx_t>(chunk.size));
      ASSERT_EQ(decoded.size(), chunk.size);
      for (duckdb::idx_t k = 0; k != decoded.size(); ++k) {
        const auto row = offset + k;
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(IdOf(row), decoded.GetValue(0, k)))
          << row;
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(TextOf(row), decoded.GetValue(1, k)))
          << row;
      }
    }
  }
}

TEST(SearchLogEntry, AReplayWithoutATableSkipsEncodedRows) {
  duckdb::DuckDB db{nullptr};
  duckdb::Connection connection{db};
  const EncodedSource source{*db.instance, 3000};
  auto record = EncodedRecord(Encoded(source, 3000));
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::ReplayStoreDelta(*connection.context, nullptr, nullptr, object,
                                stream, sdb::catalog::BuildVersions().written);
  object.End();
  EXPECT_EQ(stream.GetPosition(), record.size());
}

TEST(SearchLogEntry, ReplayRefusesEncodedRowsThatDoNotMatchTheirRecord) {
  constexpr uint64_t kRows = 3000;
  duckdb::DuckDB db{nullptr};
  duckdb::Connection connection{db};
  auto& context = *connection.context;
  const EncodedSource source{*db.instance, kRows};
  {
    auto rows = Encoded(source, kRows);
    rows.columns = {1, 3};
    EXPECT_EQ(
      EncodedRefusal(context, EncodedRecord(std::move(rows))),
      "search WAL: encoded rows that hold other columns than their record "
      "names");
  }
  {
    auto rows = Encoded(source, kRows);
    rows.columns = {1};
    EXPECT_EQ(
      EncodedRefusal(context, EncodedRecord(std::move(rows))),
      "search WAL: encoded rows that hold other columns than their record "
      "names");
  }
  {
    auto rows = Encoded(source, kRows);
    ++rows.encoded.rows;
    EXPECT_EQ(EncodedRefusal(context, EncodedRecord(std::move(rows))),
              "search WAL: encoded rows with a column of another length");
  }
  {
    auto rows = Encoded(source, kRows);
    ++rows.encoded.sizes.footer;
    EXPECT_NE(EncodedRefusal(context, EncodedRecord(std::move(rows))), "");
  }
}

TEST(SearchLogEntry, RowsAreEncodedOnlyWhenEveryColumnCopiesAsBlocks) {
  constexpr uint64_t kRows = 3000;
  duckdb::DuckDB db{nullptr};
  const EncodedSource flat{*db.instance, kRows};
  EXPECT_EQ(flat.Copy(kRows).rows, kRows);
  EXPECT_EQ(flat.Copy(kRows + 1).rows, 0u);
  EXPECT_EQ(sdb::search::CopyColumnRows(*flat.file, {}, kRows).rows, 0u);

  const std::vector<SourceColumn> nested{
    {.id = 1, .type = duckdb::LogicalType::BIGINT, .value_of = &IdOf},
    {.id = 2,
     .type = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT),
     .value_of = &ListOf},
  };
  const EncodedSource lists{*db.instance, kRows, nested};
  EXPECT_EQ(lists.Copy(kRows).rows, 0u);

  irs::StagedColumn staged{.id = 1, .type = duckdb::LogicalType::BIGINT};
  for (uint64_t at = 0; at < kRows;) {
    const auto take = std::min<duckdb::idx_t>(kRows - at, STANDARD_VECTOR_SIZE);
    duckdb::Vector values{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t k = 0; k != take; ++k) {
      values.SetValue(k, IdOf(at + k));
    }
    duckdb::FlatVector::SetSize(values, take);
    staged.chunks.push_back(irs::WriteChunk{std::move(values), take});
    at += take;
  }
  std::vector<std::unique_ptr<irs::ColumnReader>> columns;
  columns.push_back(
    irs::HotColumnReader::Make(*db.instance, std::move(staged), nullptr));
  const irs::SegmentColumns hot{*db.instance, std::move(columns)};
  EXPECT_EQ(sdb::search::CopyColumnRows(hot, hot.Columns(), kRows).rows, 0u);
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
  sdb::search::ReplayStoreDelta(context, &replay,
                                &duckdb::Catalog::GetSystemCatalog(context),
                                object, stream, file);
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
  sdb::search::ReplayStoreDelta(*connection.context, nullptr, nullptr, object,
                                stream, sdb::test::SdbVersion(1));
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

}  // namespace
