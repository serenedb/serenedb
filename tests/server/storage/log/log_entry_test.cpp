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
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/compression/frames.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/log/log.hpp"
#include "server/session/connection.hpp"
#include "server/storage/log/frame_stream.hpp"
#include "server/storage/log/log_entry.hpp"
#include "server/storage/log/store_replay.hpp"
#include "server/storage/store_commit.hpp"
#include "tests/iresearch/storage_versions.hpp"

namespace {

using sdb::search::LoggedRows;
using sdb::search::RowRuns;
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

  duckdb::Connection connection;
  sdb::search::StoreReplay replay;
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  try {
    sdb::search::ReplayStoreDelta(*connection.context, replay, object, stream,
                                  irs::BuildVersions().written);
    ADD_FAILURE() << "replayed packed rows with bytes after their chunks";
  } catch (const irs::SqlException& e) {
    EXPECT_STREQ(e.what(), "search WAL: rows longer than their chunks");
  }
}

TEST(SearchLogEntry, APieceSpansInsertsWithDifferentColumns) {
  constexpr size_t kRows = 250;
  constexpr uint64_t kFirst = 7;
  const std::vector<std::vector<irs::field_id>> layouts{{1, 2}, {1, 2}, {3, 2}};
  std::mt19937_64 random{1};
  StoreDelta delta;
  uint64_t first = kFirst;
  for (const auto& columns : layouts) {
    auto rows = Rows(60, kRows, random);
    rows.first = first;
    rows.columns = columns;
    first += kRows;
    delta.rows.push_back(std::move(rows));
  }
  auto record = PackedRecord(delta);

  duckdb::Connection connection;
  sdb::search::StoreReplay replay;
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::ReplayStoreDelta(*connection.context, replay, object, stream,
                                irs::BuildVersions().written);
  object.End();
  EXPECT_EQ(stream.GetPosition(), record.size());
  EXPECT_EQ(replay.MemoryEnd(), first);
  const auto& pieces = replay.Cut();
  ASSERT_EQ(pieces.size(), 1);
  size_t rows = 0;
  for (const auto& chunk : replay.Chunks(pieces.front())) {
    EXPECT_EQ(*chunk.columns, layouts.at((chunk.first - kFirst) / kRows));
    rows += chunk.rows->size();
  }
  EXPECT_EQ(rows, layouts.size() * kRows);
}

TEST(SearchLogEntry, APieceHoldsNoMoreRowsThanASegment) {
  const auto columns =
    std::make_shared<const std::vector<sdb::connector::ColumnId>>();
  sdb::search::StoreReplay replay;
  for (const duckdb::idx_t rows : {1, irs::doc_limits::kMaxDocs}) {
    auto chunk = std::make_unique<duckdb::DataChunk>();
    chunk->SetCardinalityUnsafe(rows);
    replay.Append(replay.MemoryEnd(), columns, std::move(chunk));
  }
  const auto& pieces = replay.Cut();
  ASSERT_EQ(pieces.size(), 2);
  EXPECT_EQ(replay.Chunks(pieces.front()).front().rows->size(), 1);
  EXPECT_EQ(replay.Chunks(pieces.back()).front().rows->size(),
            irs::doc_limits::kMaxDocs);
}

constexpr uint64_t kSegment = 7;

StoreDelta Added(duckdb::StorageVersion version) {
  StoreDelta delta;
  auto& added = delta.add.emplace_back();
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
  duckdb::Connection connection;
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  sdb::search::StoreReplay replay;
  sdb::search::ReplayStoreDelta(*connection.context, replay, object, stream,
                                file);
  object.End();
  if (replay.Segments().empty()) {
    return std::nullopt;
  }
  return replay.Segments().begin()->second.logged;
}

std::string Refusal(std::string record, duckdb::StorageVersion file) {
  try {
    Replayed(std::move(record), file);
  } catch (const irs::SqlException& e) {
    return e.what();
  }
  return {};
}

irs::SegmentEntry Segment(uint64_t id, uint64_t columns, uint64_t index) {
  irs::SegmentEntry segment{.rows = 5, .version = irs::BuildVersions().written};
  segment.files.id = id;
  segment.files.Add(irs::kSegFile, id, 1, {});
  segment.files.Add(irs::kColFile, columns, 10, {});
  segment.files.Add(irs::kIdxFile, index, 100, {});
  return segment;
}

uint64_t ReplayedFiles(sdb::search::StoreReplay& replay,
                       const StoreDelta& delta) {
  auto record = Record(delta);
  duckdb::Connection connection;
  duckdb::MemoryStream stream{
    reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
  duckdb::BinaryDeserializer object{stream};
  object.Begin();
  const auto bytes = sdb::search::ReplayStoreDelta(
    *connection.context, replay, object, stream, irs::BuildVersions().written);
  object.End();
  return bytes;
}

TEST(SearchLogEntry, AReplayCountsTheLargerOfTheFilesAddedAndDropped) {
  sdb::search::StoreReplay replay;
  EXPECT_EQ(replay.FileBytes(), 0);

  StoreDelta added;
  added.add = {Segment(1, 1, 1), Segment(2, 2, 2)};
  EXPECT_EQ(ReplayedFiles(replay, added), 222);
  EXPECT_EQ(replay.FileBytes(), 222);

  StoreDelta rewritten;
  rewritten.drop = {1};
  rewritten.add = {Segment(3, 1, 3)};
  EXPECT_EQ(ReplayedFiles(replay, rewritten), 101);
  EXPECT_EQ(replay.FileBytes(), 222);

  StoreDelta merged;
  merged.drop = {2, 3};
  merged.add = {Segment(4, 4, 4)};
  EXPECT_EQ(ReplayedFiles(replay, merged), 222);
  EXPECT_EQ(replay.FileBytes(), 111);

  StoreDelta emptied;
  emptied.drop = {4};
  EXPECT_EQ(ReplayedFiles(replay, emptied), 111);
  EXPECT_EQ(replay.FileBytes(), 0);
}

using Places = std::vector<std::pair<uint64_t, uint64_t>>;
using Runs = std::map<uint64_t, Places>;

std::string AddRecord(uint64_t kinds, std::span<const uint64_t> sizes,
                      std::span<const Places> runs = {}) {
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
  object.WriteOptionalList(
    108, "runs", runs.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      const auto& places = runs[i];
      list.WriteObject([&](duckdb::BinarySerializer& segment) {
        segment.WriteList(
          100, "rows", places.size(),
          [&](duckdb::BinarySerializer::List& rows, duckdb::idx_t run) {
            rows.WriteElement<uint64_t>(places[run].first);
          });
        segment.WriteList(
          101, "places", places.size(),
          [&](duckdb::BinarySerializer::List& listed, duckdb::idx_t run) {
            listed.WriteElement<uint64_t>(places[run].second);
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
  EXPECT_EQ(delta.add.front().files, logged->files);
  EXPECT_EQ(5, logged->rows);
  EXPECT_EQ(written, logged->version);
}

class RunsReplay {
 public:
  void Replay(const StoreDelta& delta) {
    auto record = Record(delta);
    duckdb::MemoryStream stream{
      reinterpret_cast<duckdb::data_ptr_t>(record.data()), record.size()};
    duckdb::BinaryDeserializer object{stream};
    object.Begin();
    sdb::search::ReplayStoreDelta(*_connection.context, _replay, object, stream,
                                  irs::BuildVersions().written);
    object.End();
  }

  Runs Segments() {
    Runs runs;
    for (const auto& [id, segment] : _replay.Segments()) {
      auto& places = runs[id];
      for (const auto& run : segment.runs) {
        places.emplace_back(run.row, run.place);
      }
    }
    return runs;
  }

  const sdb::search::StoreReplay& State() const { return _replay; }

 private:
  duckdb::Connection _connection;
  sdb::search::StoreReplay _replay;
};

StoreDelta AddedSegments(const Runs& segments) {
  StoreDelta delta;
  for (const auto& [id, places] : segments) {
    auto entry = Added(irs::BuildVersions().written).add.front();
    entry.files.id = id;
    delta.add.push_back(std::move(entry));
    if (places.empty()) {
      continue;
    }
    RowRuns runs;
    for (const auto& [row, place] : places) {
      runs.push_back({.row = row, .place = place});
    }
    delta.runs.push_back(std::make_shared<const RowRuns>(std::move(runs)));
  }
  return delta;
}

TEST(SearchLogEntry, SegmentsWithoutAnInsertionOrderHaveNoRuns) {
  RunsReplay replay;
  const Runs segments{{4, {}}, {9, {}}};
  replay.Replay(AddedSegments(segments));
  EXPECT_FALSE(replay.State().InsertionOrder());
  EXPECT_EQ(segments, replay.Segments());
  EXPECT_EQ(0, replay.State().MemoryEnd());
}

TEST(SearchLogEntry, AnInsertionOrderPutsTheOldSegmentsInFront) {
  RunsReplay replay;
  replay.Replay(AddedSegments({{4, {}}, {9, {}}}));
  auto delta = AddedSegments({{11, {{0, 113}}}, {12, {{0, 110}, {3, 118}}}});
  delta.insertion_order = 100;
  replay.Replay(delta);
  EXPECT_TRUE(replay.State().InsertionOrder());
  EXPECT_EQ((Runs{{4, {{0, 100}}},
                  {9, {{0, 105}}},
                  {11, {{0, 113}}},
                  {12, {{0, 110}, {3, 118}}}}),
            replay.Segments());
  EXPECT_EQ(120, replay.State().MemoryEnd());
}

TEST(SearchLogEntry, AMergeTakesTheRunsTheLogGivesIt) {
  RunsReplay replay;
  auto written = AddedSegments({{1, {{0, 0}}}, {2, {{0, 5}}}, {3, {{0, 10}}}});
  written.insertion_order = 0;
  replay.Replay(written);
  auto merged = AddedSegments({{4, {{0, 0}, {2, 7}}}});
  merged.drop = {1, 2};
  replay.Replay(merged);
  EXPECT_EQ((Runs{{3, {{0, 10}}}, {4, {{0, 0}, {2, 7}}}}), replay.Segments());
  EXPECT_EQ(15, replay.State().MemoryEnd());
}

TEST(SearchLogEntry, ReplacedRowsMayLeaveATableWithoutAnInsertionOrder) {
  RunsReplay replay;
  auto written = AddedSegments({{1, {{0, 0}}}});
  written.insertion_order = 0;
  replay.Replay(written);
  auto replaced = AddedSegments({{2, {}}});
  replaced.any_order = true;
  replaced.drop = {1};
  replay.Replay(replaced);
  EXPECT_FALSE(replay.State().InsertionOrder());
  EXPECT_EQ((Runs{{2, {}}}), replay.Segments());
}

TEST(SearchLogEntry, ReplacedRowsStartTheirPlacesBehindTheOldOnes) {
  RunsReplay replay;
  auto written = AddedSegments({{1, {{0, 0}}}});
  written.insertion_order = 0;
  replay.Replay(written);
  EXPECT_EQ(0, replay.State().FirstPlace());
  auto replaced = AddedSegments({{2, {{0, 5}}}, {3, {{0, 10}}}});
  replaced.first_place = 5;
  replaced.drop = {1};
  replay.Replay(replaced);
  EXPECT_TRUE(replay.State().InsertionOrder());
  EXPECT_EQ(5, replay.State().FirstPlace());
  EXPECT_EQ((Runs{{2, {{0, 5}}}, {3, {{0, 10}}}}), replay.Segments());
  EXPECT_EQ(15, replay.State().MemoryEnd());
  auto unordered = AddedSegments({{4, {}}});
  unordered.any_order = true;
  unordered.drop = {2, 3};
  replay.Replay(unordered);
  EXPECT_FALSE(replay.State().InsertionOrder());
  EXPECT_EQ(0, replay.State().FirstPlace());
}

TEST(SearchLogEntry, ReplayRefusesSegmentsWithoutTheRunsOfTheirRows) {
  const auto written = irs::BuildVersions().written;
  const uint64_t sizes[] = {50};
  const auto refusal = [&](const std::vector<Places>& runs) {
    return Refusal(AddRecord(irs::kSegFile, sizes, runs), written);
  };
  constexpr std::string_view kUnplaced =
    "search WAL: segments without the places of their rows";
  EXPECT_EQ("", refusal({{{0, 0}, {3, 7}}}));
  EXPECT_EQ(kUnplaced, refusal({{{0, 0}}, {{0, 5}}}));
  auto ordered = AddedSegments({{4, {}}});
  EXPECT_EQ("", Refusal(Record(ordered), written));
  ordered.insertion_order = 0;
  EXPECT_EQ(kUnplaced, Refusal(Record(ordered), written));
  constexpr std::string_view kPlaces =
    "search WAL: the places of a segment's rows";
  EXPECT_EQ(kPlaces, refusal({{}}));
  EXPECT_EQ(kPlaces, refusal({{{1, 0}}}));
  EXPECT_EQ(kPlaces, refusal({{{0, 0}, {3, 7}, {3, 9}}}));
}

TEST(SearchLogEntry, AFileRecordsItsIdOnlyWhenItDiffersFromItsSegment) {
  const auto written = irs::BuildVersions().written;
  auto own = Added(written);
  auto& files = own.add.front().files;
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
  delta.add.push_back(*logged);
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
