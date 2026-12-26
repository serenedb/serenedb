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

#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/function/type_constructor.hpp>
#include <iresearch/index/storage_versions.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "../engine_context.hpp"
#include "catalog/definition.hpp"
#include "catalog/definition_io.hpp"
#include "catalog/record.hpp"
#include "every_kind.hpp"
#include "objects.hpp"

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

void Read(LogContents& contents, const RecordBuffer& record) {
  auto payload = PayloadOf(record);
  ReadRecord(sdb::test::EngineContext(), contents, payload,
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

TEST(RecordTest, AUserOfATypeHoldsItsOid) {
  constexpr auto kTable = test::Stored(10);
  constexpr auto kMood = test::Stored(30);
  constexpr auto kPair = test::Stored(31);
  constexpr duckdb::idx_t kLabels = 1'000;
  duckdb::Vector labels{duckdb::LogicalType::VARCHAR, kLabels};
  auto* names = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(labels);
  for (duckdb::idx_t i = 0; i != kLabels; ++i) {
    names[i] =
      duckdb::StringVector::AddString(labels, absl::StrCat("label_", i));
  }
  const auto mood = test::Make<TypeDefinition>(
    kMood, kSchema, "mood",
    {.type = duckdb::LogicalType::ENUM(labels, kLabels)});
  const auto mood_type = duckdb::TypeOf(*mood);
  const auto pair =
    test::Make<TypeDefinition>(kPair, kSchema, "pair",
                               {.type = duckdb::LogicalType::STRUCT({
                                  {"number", duckdb::LogicalType::INTEGER},
                                  {"mood", mood_type},
                                })});
  TableDefinition definition;
  definition.columns = {
    test::MakeColumn(test::Stored(11), "one", mood_type),
    test::MakeColumn(test::Stored(12), "many",
                     duckdb::LogicalType::LIST(mood_type)),
    test::MakeColumn(test::Stored(13), "pair", duckdb::TypeOf(*pair)),
  };
  const auto table =
    test::Make<TableDefinition>(kTable, kSchema, "t", std::move(definition));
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
  const auto& written = table->As<TableDefinition>().columns;
  const auto& read = contents.objects.at(kTable)->As<TableDefinition>().columns;
  ASSERT_EQ(read.size(), written.size());
  for (size_t i = 0; i != read.size(); ++i) {
    EXPECT_TRUE(read[i].type.EqualsIncludingCollation(written[i].type));
    EXPECT_EQ(read[i].type.ToString(), written[i].type.ToString());
  }

  RecordWriter writer{*version};
  const Object* const without_its_types[] = {table.get()};
  writer.Objects(without_its_types, {});
  const auto record = std::move(writer).Finish();
  LogContents damaged;
  EXPECT_NE(Refusal([&] { Read(damaged, record); }).find("the WAL is damaged"),
            std::string::npos);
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
