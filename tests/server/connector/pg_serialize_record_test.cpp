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

#include <duckdb/common/types.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/common/types/vector.hpp>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "pg/deserialize.h"
#include "pg/serialize.h"
#include "server/utils/message_buffer.h"

namespace {

using duckdb::LogicalType;
using duckdb::Value;
using sdb::pg::VarFormat;

struct Case {
  LogicalType type;
  Value value;
};

sdb::pg::SerializationContext Context() {
  sdb::pg::SerializationContext ctx;
  ctx.caches = std::make_unique<sdb::pg::SerializationCaches>();
  return ctx;
}

std::string Render(sdb::pg::SerializationContext& ctx, const LogicalType& type,
                   VarFormat format,
                   const duckdb::RecursiveUnifiedVectorFormat& decoded) {
  std::string out;
  sdb::message::Buffer buffer{
    64, 4096, 1, [&](sdb::message::SequenceView view) {
      for (const auto piece : view) {
        out.append(static_cast<const char*>(piece.data()), piece.size());
      }
    }};
  {
    sdb::message::Writer writer{buffer};
    ctx.writer = &writer;
    sdb::pg::GetSerialization(type, format, ctx)(ctx, decoded, 0);
    writer.Commit(true);
  }
  buffer.FlushDone();
  ctx.writer = nullptr;
  return out;
}

duckdb::Vector Holding(const Case& item) {
  duckdb::Vector vector{item.type, 1};
  vector.SetValue(0, item.value);
  return vector;
}

void Decode(const duckdb::Vector& vector,
            duckdb::RecursiveUnifiedVectorFormat& decoded) {
  decoded.children.clear();
  duckdb::Vector::RecursiveToUnifiedFormat(vector, 1, decoded);
}

std::string Fresh(const Case& item, VarFormat format) {
  auto ctx = Context();
  const auto vector = Holding(item);
  duckdb::RecursiveUnifiedVectorFormat decoded;
  Decode(vector, decoded);
  return Render(ctx, item.type, format, decoded);
}

LogicalType Texts() {
  return LogicalType::STRUCT({{"title", LogicalType::VARCHAR},
                              {"company", LogicalType::VARCHAR},
                              {"city", LogicalType::VARCHAR}});
}

LogicalType Numbers() {
  return LogicalType::STRUCT({{"start_year", LogicalType::BIGINT},
                              {"end_year", LogicalType::BIGINT},
                              {"score", LogicalType::BIGINT}});
}

LogicalType Mixed() {
  return LogicalType::STRUCT(
    {{"since", LogicalType::DATE}, {"name", LogicalType::VARCHAR}});
}

Value TextsValue(int i) {
  return Value::STRUCT(
    Texts(), {Value{"staff engineer at a large company " + std::to_string(i)},
              Value{"a company with a rather long name " + std::to_string(i)},
              Value{"a city with a rather long name " + std::to_string(i)}});
}

Value NumbersValue(int i) {
  return Value::STRUCT(Numbers(),
                       {Value::BIGINT(1990 + i), Value::BIGINT(2000 + i),
                        Value::BIGINT(7000000 + i)});
}

Value MixedValue(int i) {
  return Value::STRUCT(Mixed(), {Value::DATE(duckdb::date_t{18000 + i}),
                                 Value{"a language with a rather long name " +
                                       std::to_string(i)}});
}

std::vector<Case> Records(int i) {
  return {
    {Texts(), TextsValue(i)},
    {Numbers(), NumbersValue(i)},
    {Mixed(), MixedValue(i)},
  };
}

std::vector<Case> ListsOfRecords(int i) {
  std::vector<Case> out;
  for (auto& item : Records(i)) {
    out.push_back({LogicalType::LIST(item.type),
                   Value::LIST(item.type, {item.value, item.value})});
  }
  return out;
}

std::vector<Case> RecordsOfRecords(int i) {
  std::vector<Case> out;
  for (auto& item : Records(i)) {
    const auto type = LogicalType::STRUCT(
      {{"inner", item.type}, {"tag", LogicalType::VARCHAR}});
    out.push_back(
      {type, Value::STRUCT(type, {item.value, Value{"a tag text value"}})});
  }
  return out;
}

void ExpectEachMatchesAFreshContext(
  const std::vector<std::vector<Case>>& rounds) {
  for (const auto format : {VarFormat::Text, VarFormat::Binary}) {
    auto shared = Context();
    duckdb::RecursiveUnifiedVectorFormat decoded;
    for (size_t round = 0; round < rounds.size(); ++round) {
      for (const auto& item : rounds[round]) {
        const auto vector = Holding(item);
        Decode(vector, decoded);
        EXPECT_EQ(Render(shared, item.type, format, decoded),
                  Fresh(item, format))
          << item.type.ToString() << ", format " << static_cast<int>(format)
          << ", round " << round;
      }
    }
  }
}

TEST(PgSerializeRecordTest,
     RecordFieldsFollowTheRecordTypeWhereverItIsDecoded) {
  ExpectEachMatchesAFreshContext({Records(0), Records(1), Records(2)});
}

TEST(PgSerializeRecordTest, RecordsInListsKeepTheirFieldsAcrossRecordTypes) {
  ExpectEachMatchesAFreshContext(
    {ListsOfRecords(0), ListsOfRecords(1), ListsOfRecords(2)});
}

TEST(PgSerializeRecordTest, RecordsInRecordsKeepTheirFieldsAcrossRecordTypes) {
  ExpectEachMatchesAFreshContext(
    {RecordsOfRecords(0), RecordsOfRecords(1), RecordsOfRecords(2)});
}

TEST(PgSerializeRecordTest, ARecordTypeKeepsItsTextAndBinaryFieldsApart) {
  auto ctx = Context();
  duckdb::RecursiveUnifiedVectorFormat decoded;
  for (const auto& item : ListsOfRecords(3)) {
    const auto vector = Holding(item);
    Decode(vector, decoded);
    for (int round = 0; round < 2; ++round) {
      for (const auto format : {VarFormat::Text, VarFormat::Binary}) {
        EXPECT_EQ(Render(ctx, item.type, format, decoded), Fresh(item, format))
          << item.type.ToString() << ", format " << static_cast<int>(format);
      }
    }
  }
}

TEST(PgSerializeRecordTest, RecordTextReadsEachFieldAsItsOwnType) {
  auto ctx = Context();
  duckdb::RecursiveUnifiedVectorFormat decoded;
  const std::pair<Case, std::string> expected[] = {
    {{Texts(), TextsValue(4)},
     "(\"staff engineer at a large company 4\","
     "\"a company with a rather long name 4\","
     "\"a city with a rather long name 4\")"},
    {{Numbers(), NumbersValue(4)}, "(1994,2004,7000004)"},
    {{Mixed(), MixedValue(4)},
     "(2019-04-18,\"a language with a rather long name 4\")"},
  };
  for (const auto& [item, text] : expected) {
    const auto vector = Holding(item);
    Decode(vector, decoded);
    const auto bytes = Render(ctx, item.type, VarFormat::Text, decoded);
    ASSERT_GE(bytes.size(), 4U);
    EXPECT_EQ(bytes.substr(4), text) << item.type.ToString();
  }
}

std::string BodyOf(const Case& item, VarFormat format) {
  return Fresh(item, format).substr(sizeof(int32_t));
}

std::vector<Case> AllRecords(int i) {
  auto out = Records(i);
  for (auto& item : ListsOfRecords(i)) {
    out.push_back(std::move(item));
  }
  for (auto& item : RecordsOfRecords(i)) {
    out.push_back(std::move(item));
  }
  return out;
}

TEST(PgSerializeRecordTest, RecordParametersDecodeWithTheirOwnFields) {
  for (const auto format : {VarFormat::Text, VarFormat::Binary}) {
    sdb::pg::DeserializeContext shared{};
    for (int round = 0; round < 3; ++round) {
      for (const auto& item : AllRecords(round)) {
        Value out{item.type};
        sdb::pg::ValueSink sink{item.type, out};
        EXPECT_TRUE(sdb::pg::GetDeserialization<sdb::pg::ValueSink>(
          item.type, format)(shared, BodyOf(item, format), sink))
          << item.type.ToString() << ", format " << static_cast<int>(format);
        EXPECT_EQ(out.ToString(), item.value.ToString())
          << item.type.ToString() << ", format " << static_cast<int>(format)
          << ", round " << round;
      }
    }
  }
}

TEST(PgSerializeRecordTest, RecordsDecodedIntoTheSameVectorKeepTheirOwnFields) {
  for (const auto format : {VarFormat::Text, VarFormat::Binary}) {
    sdb::pg::DeserializeContext shared{};
    std::optional<duckdb::Vector> slot;
    for (int round = 0; round < 3; ++round) {
      for (const auto& item : AllRecords(round)) {
        slot.emplace(item.type, 1);
        sdb::pg::VectorSink sink{*slot, 0};
        EXPECT_TRUE(sdb::pg::GetDeserialization<sdb::pg::VectorSink>(
          item.type, format)(shared, BodyOf(item, format), sink))
          << item.type.ToString() << ", format " << static_cast<int>(format);
        EXPECT_EQ(slot->GetValue(0).ToString(), item.value.ToString())
          << item.type.ToString() << ", format " << static_cast<int>(format)
          << ", round " << round;
      }
    }
  }
}

}  // namespace
