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

#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/index/storage_versions.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/log/definition_io.hpp"
#include "server/catalog/log/record.hpp"
#include "server/function/type_constructor.hpp"
#include "tests/server/catalog/every_kind.hpp"
#include "tests/server/catalog/objects.hpp"
#include "tests/server/engine_context.hpp"

namespace sdb::catalog {
namespace {

constexpr auto kPlace = test::Stored(1);
constexpr auto kSchema = test::Stored(2);
constexpr auto kSequence = test::Stored(3);
constexpr auto kCounter = test::Stored(4);
constexpr auto kOrigin = test::Stored(5);
constexpr auto kTablespace = test::Stored(6);

std::vector<uint8_t> PayloadOf(const RecordBuffer& record) {
  std::vector<uint8_t> payload;
  payload.reserve(record.PayloadBytes());
  record.ForEachPayload(
    [&](std::span<const uint8_t> part) { payload.append_range(part); });
  return payload;
}

uint64_t Read(LogContents& contents, const RecordBuffer& record) {
  auto payload = PayloadOf(record);
  return ReadRecord(sdb::test::EngineContext(), contents, payload,
                    irs::BuildVersions().written);
}

RecordBuffer Changes(std::vector<ObjectPtr> objects,
                     std::vector<Oid> drops = {}) {
  std::vector<const Object*> puts;
  for (const auto& object : objects) {
    puts.push_back(object.get());
  }
  RecordWriter writer;
  writer.Objects(puts, drops);
  return std::move(writer).Finish();
}

std::string BytesOf(const Object& object) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer sink{stream};
  WriteObject(sink, object);
  return {reinterpret_cast<const char*>(stream.GetData()),
          stream.GetPosition()};
}

ObjectPtr Sequence(std::string name = "numbers") {
  SequenceDefinition definition;
  definition.type = duckdb::LogicalType::BIGINT;
  definition.max = 100;
  definition.counter = kCounter;
  return test::Make<SequenceDefinition>(kSequence, kSchema, std::move(name),
                                        std::move(definition));
}

RecordBuffer RenamedSequence() {
  const auto before = Sequence();
  const auto after = Sequence("renamed");
  const ObjectChange change{.before = before.get(), .after = after.get()};
  RecordWriter writer;
  writer.Changes({&change, 1});
  return std::move(writer).Finish();
}

ObjectPtr Tablespace() {
  TablespaceDefinition definition;
  definition.location = "/data/fast";
  return test::Make<TablespaceDefinition>(kTablespace, 0, "fast",
                                          std::move(definition));
}

std::vector<ObjectPtr> Place() {
  return {test::Make<DatabaseDefinition>(kPlace, 0, "d"),
          test::Make<SchemaDefinition>(kSchema, kPlace, "s")};
}

std::string Refusal(const auto& read) {
  try {
    read();
  } catch (const irs::SqlException& e) {
    return e.what();
  }
  return {};
}

ObjectPtr Enum(Oid oid, duckdb::idx_t count) {
  duckdb::Vector labels{duckdb::LogicalType::VARCHAR, count};
  auto* names = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(labels);
  for (duckdb::idx_t i = 0; i != count; ++i) {
    names[i] =
      duckdb::StringVector::AddString(labels, absl::StrCat("label_", i));
  }
  return test::Make<TypeDefinition>(
    oid, kSchema, "mood", {.type = duckdb::LogicalType::ENUM(labels, count)});
}

ObjectPtr Struct(Oid oid, duckdb::child_list_t<duckdb::LogicalType> fields) {
  return test::Make<TypeDefinition>(
    oid, kSchema, "pair",
    {.type = duckdb::LogicalType::STRUCT(std::move(fields))});
}

ObjectPtr TableOf(Oid oid, std::span<const duckdb::LogicalType> types) {
  TableDefinition definition;
  for (const auto& type : types) {
    const auto column = oid + 1 + definition.columns.size();
    definition.columns.push_back(test::MakeColumn(
      static_cast<Oid>(column), absl::StrCat("c", column), type));
  }
  return test::Make<TableDefinition>(oid, kSchema, absl::StrCat("t", oid),
                                     std::move(definition));
}

void ExpectTypesOf(const Object& table, const LogContents& contents) {
  const auto& written = table.As<TableDefinition>().columns;
  const auto& read =
    contents.objects.at(table.header.oid)->As<TableDefinition>().columns;
  ASSERT_EQ(read.size(), written.size());
  for (size_t i = 0; i != read.size(); ++i) {
    EXPECT_TRUE(read[i].type.EqualsIncludingCollation(written[i].type));
    EXPECT_EQ(read[i].type.ToString(), written[i].type.ToString());
  }
}

TEST(RecordTest, APutReplacesAndADropForgets) {
  LogContents contents;
  Read(contents, Changes(Place()));
  Read(contents, Changes({Sequence()}));
  Read(contents, OidsRecord(1'000'000));
  Read(contents, OidsRecord(900'000));
  EXPECT_EQ(contents.oids, 1'000'000);
  {
    const auto version = VersionOf(contents);
    EXPECT_EQ(version->Find({kPlace, NameSet::Schemas, "s"}), kSchema);
    EXPECT_EQ(version->Find({kSchema, NameSet::Relations, "numbers"}),
              kSequence);
  }
  Read(contents,
       Changes({test::Make<SchemaDefinition>(kSchema, kPlace, "renamed")},
               {kSequence}));
  const auto version = VersionOf(contents);
  EXPECT_EQ(version->Find({kPlace, NameSet::Schemas, "s"}), 0);
  EXPECT_EQ(version->Find({kPlace, NameSet::Schemas, "renamed"}), kSchema);
  EXPECT_FALSE(version->Find(kSequence));
}

TEST(RecordTest, AChangeIsOneOfTheObjectItIsFor) {
  LogContents contents;
  Read(contents, Changes({Sequence()}));
  Read(contents, RenamedSequence());
  const auto& sequence = *contents.objects.at(kSequence);
  EXPECT_EQ(sequence.header.name, "renamed");
  EXPECT_EQ(sequence.As<SequenceDefinition>().max, 100);
}

TEST(RecordTest, TheLastStateOfACounterCounts) {
  LogContents contents;
  auto objects = Place();
  objects.push_back(Sequence());
  Read(contents, Changes(std::move(objects)));
  const CounterState states[] = {
    {.counter = kCounter, .value = {.last = 32, .called = true}},
    {.counter = kCounter, .value = {.last = 7}},
    {.counter = test::Stored(99), .value = {.last = 1}},
  };
  for (const auto& state : states) {
    Read(contents, CountersRecord({&state, 1}));
  }
  EXPECT_EQ(contents.counters.at(kCounter), states[1].value);
  EXPECT_TRUE(VersionOf(contents)->Find(kSequence));
}

TEST(RecordTest, PositionsFollowTheirObject) {
  const auto advance = [](Oid object, uint64_t position) {
    const ProgressState state{.object = object,
                              .change = {.position = position}};
    RecordWriter writer;
    writer.Progress({&state, 1});
    return std::move(writer).Finish();
  };
  LogContents contents;
  Read(contents, Changes({test::Make<OriginDefinition>(kOrigin, 0, "o")}));
  Read(contents, advance(kOrigin, 50));
  Read(contents, advance(kOrigin, 40));
  Read(contents, advance(test::Stored(99), 60));
  EXPECT_EQ(contents.progress.at(kOrigin).position, 50);
  EXPECT_FALSE(contents.progress.contains(test::Stored(99)));
  Read(contents, Changes({}, {kOrigin}));
  EXPECT_TRUE(contents.progress.empty());
}

TEST(RecordTest, ADroppedTablespaceWaitsForItsRelease) {
  LogContents contents;
  Read(contents, Changes({Tablespace()}));
  EXPECT_TRUE(contents.unreleased.empty());
  Read(contents, Changes({}, {kTablespace}));
  EXPECT_EQ(contents.unreleased.at(kTablespace), "/data/fast");
  Read(contents, ReleasedRecord(kTablespace));
  EXPECT_TRUE(contents.unreleased.empty());
}

TEST(RecordTest, OnlyTheLastRecordSaysThatTheServerStopped) {
  LogContents contents;
  Read(contents, StoppedRecord(true));
  EXPECT_TRUE(contents.stopped);
  Read(contents, StoppedRecord(false));
  EXPECT_FALSE(contents.stopped);
  Read(contents, StoppedRecord(true));
  Read(contents, OidsRecord(1'000'000));
  EXPECT_FALSE(contents.stopped);
}

TEST(RecordTest, WhatIsMissingIsADamagedLog) {
  LogContents contents;
  EXPECT_NE(Refusal([&] {
              Read(contents, Changes({}, {kSchema}));
            }).find("the WAL is damaged"),
            std::string::npos);
  EXPECT_NE(Refusal([&] {
              Read(contents, RowsRecord(kSequence, {}));
            }).find("the WAL is damaged"),
            std::string::npos);
  EXPECT_NE(Refusal([&] {
              Read(contents, RenamedSequence());
            }).find("the WAL is damaged"),
            std::string::npos);
  Read(contents, Changes({test::Make<SchemaDefinition>(kSchema, kPlace, "s")}));
  EXPECT_NE(Refusal([&] { VersionOf(contents); }).find("the WAL is damaged"),
            std::string::npos);
}

TEST(RecordTest, ARecordCountsTheFilesItAddsAndDrops) {
  search::StoreDelta delta;
  auto& segment = delta.add.emplace_back();
  segment.files.id = 7;
  segment.files.Add(irs::kSegFile, 7, 50, {});
  segment.files.Add(irs::kColFile, 7, 100, {});
  segment.rows = 5;
  segment.version = irs::BuildVersions().written;
  delta.file_bytes = 150;

  LogContents contents;
  auto objects = Place();
  objects.push_back(Sequence());
  EXPECT_EQ(Read(contents, Changes(std::move(objects))), 0);
  const auto added = RowsRecord(kSequence, delta);
  EXPECT_EQ(added.FileBytes(), 150);
  EXPECT_EQ(Read(contents, added), 150);
  EXPECT_EQ(contents.rows.at(kSequence).FileBytes(), 150);
  EXPECT_EQ(Read(contents, Changes({}, {kSequence})), 150);
  EXPECT_FALSE(contents.rows.contains(kSequence));
}

TEST(RecordTest, AUserOfATypeHoldsItsOid) {
  constexpr auto kTable = test::Stored(10);
  const auto mood = Enum(test::Stored(30), 1'000);
  const auto mood_type = duckdb::TypeOf(*mood);
  const auto pair =
    Struct(test::Stored(31),
           {{"number", duckdb::LogicalType::INTEGER}, {"mood", mood_type}});
  const duckdb::LogicalType types[] = {
    mood_type, duckdb::LogicalType::LIST(mood_type), duckdb::TypeOf(*pair)};
  const auto table = TableOf(kTable, types);
  auto objects = Place();
  objects.append_range(std::vector{mood, pair, table});
  const auto version = test::VersionOf(objects);

  LogContents contents;
  size_t bytes = 0;
  for (const auto& record : CatalogRecords(*version, 1, {})) {
    bytes += record.PayloadBytes();
    Read(contents, record);
  }
  EXPECT_LT(bytes, BytesOf(*mood).size() + 500);
  ExpectTypesOf(*table, contents);

  RecordWriter writer{nullptr, *version};
  const Object* const without_its_types[] = {table.get()};
  writer.Objects(without_its_types, {});
  const auto record = std::move(writer).Finish();
  LogContents damaged;
  EXPECT_NE(Refusal([&] { Read(damaged, record); }).find("the WAL is damaged"),
            std::string::npos);
}

TEST(RecordTest, ATypeThatWasNotReadYetIsWrittenInFull) {
  constexpr auto kPair = test::Stored(20);
  const auto mood = Enum(test::Stored(30), 3);
  const auto mood_type = duckdb::TypeOf(*mood);
  const auto pair_before =
    Struct(kPair, {{"number", duckdb::LogicalType::INTEGER}});
  const auto pair_after = Struct(
    kPair, {{"number", duckdb::LogicalType::INTEGER}, {"mood", mood_type}});
  const duckdb::LogicalType types_before[] = {duckdb::TypeOf(*pair_before)};
  const duckdb::LogicalType types_after[] = {duckdb::TypeOf(*pair_after),
                                             mood_type};
  const auto older_before = TableOf(test::Stored(10), types_before);
  const auto older_after =
    TableOf(test::Stored(10), std::span{types_after}.first(1));
  const auto newer = TableOf(test::Stored(40), types_after);
  auto objects = Place();
  objects.append_range(std::vector{pair_before, older_before});
  const auto before = test::VersionOf(objects);
  objects = Place();
  objects.append_range(std::vector{pair_after, mood, older_after, newer});
  const auto after = test::VersionOf(objects);

  LogContents contents;
  for (const auto& record : CatalogRecords(*before, 1, {})) {
    Read(contents, record);
  }
  ExpectTypesOf(*older_before, contents);
  RecordWriter writer{before.get(), *after};
  const Object* const added[] = {mood.get(), newer.get()};
  writer.Objects(added, {});
  const ObjectChange changes[] = {
    {.before = older_before.get(), .after = older_after.get()},
    {.before = pair_before.get(), .after = pair_after.get()},
  };
  writer.Changes(changes);
  Read(contents, std::move(writer).Finish());
  ExpectTypesOf(*older_after, contents);
  ExpectTypesOf(*newer, contents);

  LogContents snapshot;
  for (const auto& record : CatalogRecords(*after, 1, {})) {
    Read(snapshot, record);
  }
  ExpectTypesOf(*older_after, snapshot);
  ExpectTypesOf(*newer, snapshot);
}

TEST(RecordTest, SomeRecordsChangeNothing) {
  const auto inert = [](const RecordBuffer& record) {
    auto payload = PayloadOf(record);
    return ChangesNothing(payload);
  };
  EXPECT_TRUE(inert(OidsRecord(1'000'000)));
  EXPECT_TRUE(inert(StoppedRecord(true)));
  EXPECT_TRUE(inert(ReleasedRecord(kTablespace)));
  const CounterState state{.counter = kCounter};
  EXPECT_FALSE(inert(CountersRecord({&state, 1})));
  EXPECT_FALSE(inert(Changes(Place())));
  EXPECT_FALSE(inert(Changes({}, {kSchema})));
  EXPECT_FALSE(inert(RenamedSequence()));
  EXPECT_FALSE(inert(RowsRecord(kSequence, {})));
}

TEST(RecordTest, TheRecordsOfACatalogHoldItsWholeState) {
  constexpr Tick kCommit = 5;
  constexpr size_t kMany = 5'000;
  std::vector<ObjectPtr> objects;
  size_t counters = 0;
  size_t positions = 0;
  for (const auto& each : test::EveryKind()) {
    auto object = std::make_shared<Object>(*each);
    if (const auto* sequence = object->If<SequenceDefinition>()) {
      object->running = std::make_shared<Counter>(
        sequence->counter,
        CounterValue{.last = static_cast<int64_t>(++counters), .called = true},
        true);
    } else if (object->header.kind == Kind::Origin ||
               object->header.kind == Kind::Subscription) {
      object->running =
        std::make_shared<Progress>(ProgressValue{.position = ++positions});
    }
    objects.push_back(std::move(object));
  }
  ASSERT_NE(counters, 0);
  ASSERT_NE(positions, 0);
  const auto place = absl::c_find_if(objects, [](const ObjectPtr& object) {
    return object->header.kind == Kind::Database;
  });
  ASSERT_NE(place, objects.end());
  const auto place_oid = (*place)->header.oid;
  for (size_t i = 0; i != kMany; ++i) {
    objects.push_back(test::Make<SchemaDefinition>(
      test::Stored(10'000 + i), place_oid, absl::StrCat("many_", i)));
  }
  const auto version = test::VersionOf(objects);
  const UnreleasedLocation unreleased{.tablespace = kTablespace,
                                      .path = "/data/old"};

  LogContents contents;
  const auto records = CatalogRecords(*version, kCommit, {&unreleased, 1});
  EXPECT_GT(records.size(), 2);
  for (const auto& record : records) {
    Read(contents, record);
  }
  EXPECT_EQ(contents.objects.size(), objects.size());
  EXPECT_EQ(contents.counters.size(), counters);
  EXPECT_EQ(contents.progress.size(), positions);
  EXPECT_EQ(contents.unreleased.at(kTablespace), "/data/old");
  for (const auto& object : objects) {
    const auto& read = *contents.objects.at(object->header.oid);
    EXPECT_EQ(read.header, object->header);
    EXPECT_EQ(BytesOf(read), BytesOf(*object)) << object->header.name;
    if (const auto* sequence = object->If<SequenceDefinition>()) {
      EXPECT_EQ(contents.counters.at(sequence->counter),
                object->RunningAs<Counter>().Value());
    } else if (contents.progress.contains(object->header.oid)) {
      EXPECT_EQ(contents.progress.at(object->header.oid).position,
                object->RunningAs<Progress>().At(kCommit).position);
    }
  }
}

}  // namespace
}  // namespace sdb::catalog
