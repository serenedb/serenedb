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

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/values/deserialize.hpp"
#include "server/formats/values/serialize.hpp"

namespace {

using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::Value;
using irs::pg::VarFormat;

constexpr idx_t kRows = 37;

std::string Collect(const sdb::message::Buffer& buffer) {
  std::string bytes;
  for (const auto piece : buffer.Written()) {
    bytes.append(reinterpret_cast<const char*>(piece.data()), piece.size());
  }
  return bytes;
}

std::string Difference(std::string_view expected, std::string_view actual) {
  size_t at = 0;
  while (at < expected.size() && at < actual.size() &&
         expected[at] == actual[at]) {
    ++at;
  }
  if (at == expected.size() && at == actual.size()) {
    return {};
  }
  const auto around = [&](std::string_view s) {
    const auto from = at < 16 ? 0 : at - 16;
    return absl::CEscape(s.substr(from, 48));
  };
  return absl::StrCat("sizes ", expected.size(), " vs ", actual.size(),
                      ", first difference at ", at, ": expected '",
                      around(expected), "', actual '", around(actual), "'");
}

irs::pg::SerializationContext Context() {
  irs::pg::SerializationContext ctx;
  ctx.bytea_output = irs::pg::ByteaOutput::Hex;
  ctx.caches = std::make_unique<irs::pg::SerializationCaches>();
  return ctx;
}

struct Mode {
  std::string name;
  std::function<void(irs::pg::SerializationContext&)> setup;
  std::function<VarFormat(size_t)> format;
  irs::pg::RowShape shape;
};

std::vector<Mode> Modes() {
  const auto all = [](VarFormat format) {
    return [format](size_t) { return format; };
  };
  const auto none = [](irs::pg::SerializationContext&) {};
  return {
    {"data row text",
     none,
     all(VarFormat::Text),
     {.tag = 'D', .field_count = true}},
    {"data row binary",
     none,
     all(VarFormat::Binary),
     {.tag = 'D', .field_count = true}},
    {"data row mixed",
     none,
     [](size_t column) {
       return column % 2 == 0 ? VarFormat::Binary : VarFormat::Text;
     },
     {.tag = 'D', .field_count = true}},
    {"copy text",
     [](irs::pg::SerializationContext& ctx) {
       irs::pg::SetCopyText(ctx, "\t", "\\N");
     },
     all(VarFormat::CopyText),
     {.tag = 'd', .delimited = true, .after = "\n"}},
    {"csv",
     [](irs::pg::SerializationContext& ctx) {
       irs::pg::SetCopyCsv(ctx, ",", '"', '"', "", "\n", false);
     },
     all(VarFormat::CopyCsv),
     {.delimited = true, .after = "\n"}},
  };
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

LogicalType Tagged(const LogicalType& inner) {
  return LogicalType::STRUCT({{"inner", inner}, {"tag", LogicalType::VARCHAR}});
}

std::string Text(std::mt19937_64& rng) {
  static constexpr std::string_view kPieces[] = {
    "staff engineer",
    " at a large company",
    ", with a comma",
    " (parenthesized)",
    " \"quoted\"",
    " back\\slash",
    " {braced}",
    "\ttab",
    "\nnew line",
    " \xc3\xbcnic\xc3\xb6\x64\x65",
    "x",
  };
  std::string out;
  const auto pieces = rng() % 4;
  for (uint64_t i = 0; i < pieces; ++i) {
    out += kPieces[rng() % std::size(kPieces)];
  }
  return out;
}

bool Dimensional(const LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::LIST ||
         type.id() == duckdb::LogicalTypeId::ARRAY ||
         type.id() == duckdb::LogicalTypeId::MAP;
}

const LogicalType& ElementOf(const LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::ARRAY
           ? duckdb::ArrayType::GetChildType(type)
           : duckdb::ListType::GetChildType(type);
}

std::vector<idx_t> Dimensions(const LogicalType& type, std::mt19937_64& rng) {
  std::vector<idx_t> dimensions;
  for (const auto* level = &type; Dimensional(*level);
       level = &ElementOf(*level)) {
    if (level->id() == duckdb::LogicalTypeId::ARRAY) {
      dimensions.push_back(duckdb::ArrayType::GetSize(*level));
    } else {
      dimensions.push_back(dimensions.empty() ? rng() % 4 : 1 + rng() % 2);
    }
    if (level->id() == duckdb::LogicalTypeId::MAP) {
      break;
    }
  }
  return dimensions;
}

Value Generate(const LogicalType& type, std::mt19937_64& rng,
               bool nullable = true,
               const std::vector<idx_t>* dimensions = nullptr,
               size_t depth = 0);

Value Entries(const LogicalType& type, std::mt19937_64& rng, idx_t count) {
  const auto& key = duckdb::MapType::KeyType(type);
  const auto& value = duckdb::MapType::ValueType(type);
  std::vector<Value> keys;
  std::vector<Value> values;
  for (idx_t i = 0; i < count; ++i) {
    keys.push_back(key.id() == duckdb::LogicalTypeId::VARCHAR
                     ? Value{absl::StrCat("key number ", i)}
                     : Value::BIGINT(static_cast<int64_t>(i)));
    values.push_back(Generate(value, rng));
  }
  return Value::MAP(key, value, std::move(keys), std::move(values));
}

Value Shaped(const LogicalType& type, std::mt19937_64& rng,
             const std::vector<idx_t>& dimensions, size_t depth) {
  if (type.id() == duckdb::LogicalTypeId::MAP) {
    return Entries(type, rng, dimensions[depth]);
  }
  const auto& element = ElementOf(type);
  std::vector<Value> items;
  for (idx_t i = 0; i < dimensions[depth]; ++i) {
    items.push_back(Dimensional(element)
                      ? Generate(element, rng, false, &dimensions, depth + 1)
                      : Generate(element, rng));
  }
  return type.id() == duckdb::LogicalTypeId::LIST
           ? Value::LIST(element, std::move(items))
           : Value::ARRAY(element, std::move(items));
}

Value Generate(const LogicalType& type, std::mt19937_64& rng, bool nullable,
               const std::vector<idx_t>* dimensions, size_t depth) {
  if (nullable && rng() % 9 == 0) {
    return Value(type);
  }
  if (Dimensional(type)) {
    if (dimensions) {
      return Shaped(type, rng, *dimensions, depth);
    }
    const auto fresh = Dimensions(type, rng);
    return Shaped(type, rng, fresh, 0);
  }
  switch (type.id()) {
    using enum duckdb::LogicalTypeId;
    case BOOLEAN:
      return Value::BOOLEAN((rng() & 1) != 0);
    case INTEGER:
      return Value::INTEGER(static_cast<int32_t>(rng()));
    case BIGINT:
      return Value::BIGINT(static_cast<int64_t>(rng() % 4'000'000'000ULL));
    case DOUBLE:
      return Value::DOUBLE(static_cast<double>(rng() % 2'000'000) / 8);
    case DECIMAL:
      return Value::DECIMAL(static_cast<int64_t>(rng() % 1'000'000'000), 18, 3);
    case DATE:
      return Value::DATE(duckdb::date_t{static_cast<int32_t>(rng() % 40'000)});
    case TIMESTAMP:
      return Value::TIMESTAMP(duckdb::timestamp_t{
        static_cast<int64_t>(rng() % 4'000'000'000'000'000ULL)});
    case VARCHAR:
      return Value{Text(rng)};
    case STRUCT: {
      std::vector<Value> fields;
      for (const auto& [_, child] : duckdb::StructType::GetChildTypes(type)) {
        fields.push_back(Generate(child, rng));
      }
      return Value::STRUCT(type, std::move(fields));
    }
    default:
      ADD_FAILURE() << "no generator for " << type.ToString();
      return Value(type);
  }
}

LogicalType RandomType(std::mt19937_64& rng, int depth) {
  static const LogicalType kLeaves[] = {
    LogicalType::BOOLEAN,        LogicalType::INTEGER, LogicalType::BIGINT,
    LogicalType::DOUBLE,         LogicalType::DATE,    LogicalType::TIMESTAMP,
    LogicalType::DECIMAL(18, 3), LogicalType::VARCHAR,
  };
  if (depth == 0 || rng() % 4 == 0) {
    return kLeaves[rng() % std::size(kLeaves)];
  }
  switch (rng() % 4) {
    case 0: {
      duckdb::child_list_t<LogicalType> fields;
      const auto count = 1 + rng() % 4;
      for (uint64_t i = 0; i < count; ++i) {
        fields.emplace_back(absl::StrCat("f", i), RandomType(rng, depth - 1));
      }
      return LogicalType::STRUCT(std::move(fields));
    }
    case 1:
      return LogicalType::LIST(RandomType(rng, depth - 1));
    case 2:
      return LogicalType::MAP(
        rng() % 2 == 0 ? LogicalType::VARCHAR : LogicalType::BIGINT,
        RandomType(rng, depth - 1));
    default:
      return LogicalType::ARRAY(RandomType(rng, depth - 1), 1 + rng() % 3);
  }
}

struct Shape {
  std::vector<LogicalType> types;
  std::vector<std::unique_ptr<duckdb::DataChunk>> chunks;
};

Shape Make(std::vector<LogicalType> types, uint64_t seed) {
  Shape shape{std::move(types), {}};
  std::mt19937_64 rng{seed};
  for (int chunk_index = 0; chunk_index < 2; ++chunk_index) {
    auto& chunk =
      *shape.chunks.emplace_back(std::make_unique<duckdb::DataChunk>());
    chunk.Initialize(
      duckdb::Allocator::DefaultAllocator(),
      std::vector<LogicalType>{shape.types.begin(), shape.types.end()}, kRows);
    for (size_t column = 0; column < shape.types.size(); ++column) {
      for (idx_t row = 0; row < kRows; ++row) {
        chunk.data[column].SetValue(row, Generate(shape.types[column], rng));
      }
    }
    chunk.SetCardinalityUnsafe(kRows);
  }
  return shape;
}

std::vector<VarFormat> FormatsOf(const Mode& mode, size_t columns) {
  std::vector<VarFormat> formats;
  for (size_t column = 0; column < columns; ++column) {
    formats.push_back(mode.format(column));
  }
  return formats;
}

std::string Fresh(const Mode& mode, const Shape& shape,
                  const duckdb::DataChunk& chunk, idx_t begin, idx_t end) {
  auto ctx = Context();
  mode.setup(ctx);
  const auto formats = FormatsOf(mode, shape.types.size());
  irs::pg::ChunkSerializer serializer{shape.types, formats, ctx};
  sdb::message::Buffer out{64, 4096};
  serializer.Write(out, ctx, chunk, begin, end, mode.shape);
  return Collect(out);
}

constexpr std::pair<idx_t, idx_t> kRanges[] = {
  {0, kRows}, {0, 5}, {5, 21}, {21, kRows}, {kRows - 1, kRows},
};

void ExpectSharedContextMatchesFresh(const std::vector<Shape>& shapes) {
  for (const auto& mode : Modes()) {
    auto shared = Context();
    mode.setup(shared);
    std::vector<std::unique_ptr<irs::pg::ChunkSerializer>> serializers;
    std::vector<std::vector<VarFormat>> formats;
    for (const auto& shape : shapes) {
      formats.push_back(FormatsOf(mode, shape.types.size()));
      serializers.push_back(std::make_unique<irs::pg::ChunkSerializer>(
        shape.types, formats.back(), shared));
    }
    for (int round = 0; round < 2; ++round) {
      for (const auto& [begin, end] : kRanges) {
        for (size_t index = 0; index < shapes.size(); ++index) {
          const auto& shape = shapes[index];
          for (const auto& chunk : shape.chunks) {
            sdb::message::Buffer out{64, 4096};
            serializers[index]->Write(out, shared, *chunk, begin, end,
                                      mode.shape);
            EXPECT_EQ(
              Difference(Fresh(mode, shape, *chunk, begin, end), Collect(out)),
              "")
              << mode.name << ", shape " << index << ", rows [" << begin << ", "
              << end << "), round " << round;
          }
        }
      }
    }
  }
}

template<typename... Shapes>
std::vector<Shape> ShapesOf(Shapes&&... shapes) {
  std::vector<Shape> out;
  (out.push_back(std::forward<Shapes>(shapes)), ...);
  return out;
}

TEST(PgSerializeRecordTest, RecordListsOfSeveralShapesEncodeAsAlone) {
  ExpectSharedContextMatchesFresh(
    ShapesOf(Make({LogicalType::BIGINT, LogicalType::LIST(Texts()),
                   LogicalType::LIST(Numbers()), LogicalType::LIST(Mixed())},
                  1),
             Make({LogicalType::BIGINT, LogicalType::LIST(Numbers()),
                   LogicalType::LIST(Mixed()), LogicalType::LIST(Texts())},
                  2),
             Make({Texts(), Numbers(), Mixed()}, 3)));
}

TEST(PgSerializeRecordTest, NestedRecordsOfSeveralShapesEncodeAsAlone) {
  ExpectSharedContextMatchesFresh(
    ShapesOf(Make({Tagged(Texts()), Tagged(Numbers()), Tagged(Mixed())}, 4),
             Make({LogicalType::MAP(LogicalType::VARCHAR, Numbers()),
                   LogicalType::LIST(LogicalType::LIST(Texts())),
                   LogicalType::ARRAY(Mixed(), 2)},
                  5),
             Make({LogicalType::LIST(Tagged(Numbers())),
                   LogicalType::MAP(LogicalType::BIGINT, Tagged(Texts())),
                   LogicalType::ARRAY(LogicalType::LIST(Mixed()), 2)},
                  6)));
}

TEST(PgSerializeRecordTest, RandomNestedTypesEncodeAsAlone) {
  for (uint64_t seed = 1; seed <= 4; ++seed) {
    std::mt19937_64 rng{seed};
    std::vector<Shape> shapes;
    for (int index = 0; index < 4; ++index) {
      std::vector<LogicalType> types;
      for (uint64_t column = 1 + rng() % 4; column > 0; --column) {
        types.push_back(RandomType(rng, 3));
      }
      shapes.push_back(Make(std::move(types), rng()));
    }
    SCOPED_TRACE(absl::StrCat("seed ", seed));
    ExpectSharedContextMatchesFresh(shapes);
  }
}

TEST(PgSerializeRecordTest, RowsBetweenDroppedOnesEncodeAsAlone) {
  std::mt19937_64 rng{5};
  std::vector<LogicalType> types{
    LogicalType::LIST(Mixed()),
    LogicalType::LIST(LogicalType::VARCHAR),
    Tagged(LogicalType::LIST(LogicalType::BIGINT)),
    LogicalType::LIST(Tagged(LogicalType::LIST(Texts()))),
    LogicalType::MAP(LogicalType::VARCHAR, Tagged(Numbers())),
    LogicalType::LIST(LogicalType::LIST(LogicalType::DOUBLE)),
  };
  for (int i = 0; i < 20; ++i) {
    types.push_back(RandomType(rng, 3));
  }
  const auto shape = Make(std::move(types), 13);
  for (const idx_t step : {3, 9, 17}) {
    std::vector<idx_t> kept;
    duckdb::SelectionVector sel{kRows};
    for (idx_t row = 1; row < kRows; row += step) {
      sel.set_index(kept.size(), row);
      kept.push_back(row);
    }
    for (const auto& chunk : shape.chunks) {
      duckdb::DataChunk sliced;
      sliced.InitializeEmpty(shape.types);
      sliced.Slice(*chunk, sel, kept.size());
      for (const auto& mode : Modes()) {
        std::string alone;
        for (const auto row : kept) {
          alone += Fresh(mode, shape, *chunk, row, row + 1);
        }
        EXPECT_EQ(Difference(alone, Fresh(mode, shape, sliced, 0, kept.size())),
                  "")
          << mode.name << ", every " << step << "th row";
        std::string pieces;
        for (idx_t begin = 0; begin < kept.size(); begin += 5) {
          pieces += Fresh(mode, shape, sliced, begin,
                          std::min<idx_t>(begin + 5, kept.size()));
        }
        EXPECT_EQ(Difference(alone, pieces), "")
          << mode.name << ", every " << step << "th row, five rows at a time";
      }
    }
  }
}

std::string BinaryOf(irs::pg::SerializationContext& ctx,
                     const duckdb::Vector& vector) {
  const auto& type = vector.GetType();
  const auto format = VarFormat::Binary;
  duckdb::DataChunk chunk;
  chunk.InitializeEmpty(std::span{&type, 1});
  chunk.data[0].Reference(vector);
  chunk.SetCardinalityUnsafe(1);
  irs::pg::ChunkSerializer serializer{std::span{&type, 1},
                                      std::span{&format, 1}, ctx};
  sdb::message::Buffer out{64, 4096};
  serializer.Write(out, ctx, chunk, 0, 1, {});
  return Collect(out);
}

duckdb::Vector Holding(const LogicalType& type, const Value& value) {
  duckdb::Vector vector{type, 1};
  vector.SetValue(0, value);
  duckdb::FlatVector::SetSize(vector, 1);
  return vector;
}

TEST(PgSerializeRecordTest,
     RecordFieldsFollowTheRecordTypeWhereverItIsDecoded) {
  std::mt19937_64 rng{7};
  std::vector<std::pair<LogicalType, Value>> cases;
  for (int round = 0; round < 3; ++round) {
    for (const auto& type :
         {Texts(), Numbers(), Mixed(), LogicalType::LIST(Texts()),
          LogicalType::LIST(Numbers()), LogicalType::LIST(Mixed()),
          Tagged(Texts()), Tagged(Numbers()), Tagged(Mixed())}) {
      cases.emplace_back(type, Generate(type, rng));
    }
  }
  auto shared = Context();
  for (const auto& [type, value] : cases) {
    const auto vector = Holding(type, value);
    auto fresh = Context();
    EXPECT_EQ(Difference(BinaryOf(fresh, vector), BinaryOf(shared, vector)), "")
      << type.ToString() << " = " << value.ToString();
  }
}

TEST(PgSerializeRecordTest, NestedValuesComeBackFromTheirBytes) {
  std::mt19937_64 rng{11};
  auto ctx = Context();
  irs::pg::DeserializeContext decoding{};
  std::vector<LogicalType> types{
    Texts(),
    Tagged(Mixed()),
    LogicalType::LIST(Mixed()),
    LogicalType::ARRAY(Numbers(), 3),
    LogicalType::MAP(LogicalType::VARCHAR, Tagged(Numbers())),
    LogicalType::LIST(Tagged(LogicalType::LIST(Texts()))),
    LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::BIGINT, 2), 3),
  };
  for (int i = 0; i < 60; ++i) {
    types.push_back(RandomType(rng, 3));
  }
  for (const auto& type : types) {
    const auto decode =
      irs::pg::GetDeserialization<irs::pg::ValueSink>(type, VarFormat::Binary);
    ASSERT_NE(decode, nullptr) << type.ToString();
    for (int round = 0; round < 10; ++round) {
      const auto value = Generate(type, rng);
      const auto bytes = BinaryOf(ctx, Holding(type, value));
      ASSERT_GE(bytes.size(), sizeof(int32_t));
      const auto size =
        static_cast<int32_t>(absl::big_endian::Load32(bytes.data()));
      if (value.IsNull()) {
        EXPECT_EQ(size, -1) << type.ToString();
        continue;
      }
      const auto body = std::string_view{bytes}.substr(sizeof(int32_t));
      ASSERT_EQ(size, body.size()) << type.ToString();
      Value back{type};
      irs::pg::ValueSink sink{type, back};
      ASSERT_TRUE(decode(decoding, body, sink)) << type.ToString();
      EXPECT_EQ(back.ToString(), value.ToString()) << type.ToString();
    }
  }
}

TEST(PgSerializeRecordTest, RecordFieldCountsFollowTheRecordType) {
  const auto wide = Texts();
  const auto narrow = LogicalType::STRUCT(
    {{"year", LogicalType::INTEGER}, {"school", LogicalType::VARCHAR}});
  const auto wide_value =
    Value::STRUCT(wide, {Value{"staff engineer at a large company"},
                         Value{"a company with a rather long name"},
                         Value{"a city with a rather long name"}});
  const auto narrow_value = Value::STRUCT(
    narrow,
    {Value::INTEGER(1999), Value{"a university with a rather long name"}});
  const auto render = [&](irs::pg::SerializationContext& ctx,
                          const LogicalType& type, const Value& value) {
    return BinaryOf(ctx, Holding(type, value));
  };
  const auto fields = [](std::string_view bytes) {
    return absl::big_endian::Load32(bytes.data() + sizeof(int32_t));
  };
  auto wide_alone = Context();
  auto narrow_alone = Context();
  const auto wide_bytes = render(wide_alone, wide, wide_value);
  const auto narrow_bytes = render(narrow_alone, narrow, narrow_value);
  ASSERT_EQ(fields(wide_bytes), 3U);
  ASSERT_EQ(fields(narrow_bytes), 2U);
  auto shared = Context();
  for (int round = 0; round < 3; ++round) {
    EXPECT_EQ(Difference(wide_bytes, render(shared, wide, wide_value)), "")
      << "round " << round;
    EXPECT_EQ(Difference(narrow_bytes, render(shared, narrow, narrow_value)),
              "")
      << "round " << round;
  }
}

std::string FieldOf(const LogicalType& type, const Value& value,
                    VarFormat format) {
  auto ctx = Context();
  const auto vector = Holding(type, value);
  duckdb::DataChunk chunk;
  chunk.InitializeEmpty(std::vector<LogicalType>{type});
  chunk.data[0].Reference(vector);
  chunk.SetCardinalityUnsafe(1);
  const std::vector<LogicalType> types{type};
  const std::vector<VarFormat> formats{format};
  irs::pg::ChunkSerializer serializer{types, formats, ctx};
  sdb::message::Buffer out{64, 4096};
  serializer.Write(out, ctx, chunk, 0, 1, {});
  return Collect(out).substr(sizeof(int32_t));
}

Value Decode(irs::pg::DeserializeContext& ctx, const LogicalType& type,
             std::string_view body, VarFormat format) {
  Value out(type);
  irs::pg::ValueSink sink{type, out};
  EXPECT_TRUE(irs::pg::GetDeserialization<irs::pg::ValueSink>(type, format)(
    ctx, body, sink))
    << type.ToString();
  return out;
}

TEST(PgSerializeRecordTest, RecordDecodersFollowTheRecordType) {
  std::mt19937_64 rng{11};
  std::vector<LogicalType> live_types;
  irs::pg::DeserializeContext shared{};
  for (int round = 0; round < 64; ++round) {
    for (const auto& make : {Texts, Numbers, Mixed}) {
      const auto type = round % 2 == 0 ? make() : LogicalType::LIST(make());
      live_types.push_back(type);
      const auto value = Generate(type, rng, false);
      for (const auto format : {VarFormat::Text, VarFormat::Binary}) {
        const auto body = FieldOf(type, value, format);
        EXPECT_EQ(Decode(shared, type, body, format).ToString(),
                  value.ToString())
          << type.ToString() << ", format " << static_cast<int>(format)
          << ", round " << round;
      }
    }
  }
}

TEST(PgSerializeRecordTest, RecordsDecodedIntoTheSameVectorKeepTheirOwnFields) {
  std::mt19937_64 rng{13};
  for (const auto format : {VarFormat::Text, VarFormat::Binary}) {
    std::vector<LogicalType> live_types;
    irs::pg::DeserializeContext shared{};
    std::optional<duckdb::Vector> slot;
    for (int round = 0; round < 16; ++round) {
      for (const auto& make : {Texts, Numbers, Mixed}) {
        const auto type = round % 2 == 0 ? make() : LogicalType::LIST(make());
        live_types.push_back(type);
        const auto value = Generate(type, rng, false);
        slot.emplace(type, 1);
        irs::pg::VectorSink sink{*slot, 0};
        EXPECT_TRUE(irs::pg::GetDeserialization<irs::pg::VectorSink>(
          type, format)(shared, FieldOf(type, value, format), sink))
          << type.ToString() << ", format " << static_cast<int>(format);
        EXPECT_EQ(slot->GetValue(0).ToString(), value.ToString())
          << type.ToString() << ", format " << static_cast<int>(format)
          << ", round " << round;
      }
    }
  }
}

TEST(PgSerializeRecordTest, BinaryValuesWithWrongLengthsAreRefused) {
  const auto decodes = [](const LogicalType& type, std::string_view body) {
    irs::pg::DeserializeContext ctx{};
    duckdb::Vector slot{type, 1};
    irs::pg::VectorSink sink{slot, 0};
    return irs::pg::GetDeserialization<irs::pg::VectorSink>(
      type, VarFormat::Binary)(ctx, body, sink);
  };
  const auto record = Mixed();
  const auto person = Value::STRUCT(
    record,
    {Value::DATE(duckdb::date_t{1}), Value{"a name longer than twelve bytes"}});
  const std::vector<std::pair<LogicalType, Value>> cases{
    {record, person},
    {LogicalType::LIST(record),
     Value::LIST(record, {person, Value(record), person})},
    {LogicalType::MAP(LogicalType::VARCHAR, record),
     Value::MAP(LogicalType::VARCHAR, record, {Value{"one"}, Value{"two"}},
                {person, Value(record)})},
  };
  for (const auto& [type, value] : cases) {
    const auto body = FieldOf(type, value, VarFormat::Binary);
    EXPECT_TRUE(decodes(type, body)) << type.ToString();
    for (size_t size = 0; size < body.size(); ++size) {
      EXPECT_FALSE(decodes(type, std::string_view{body}.substr(0, size)))
        << type.ToString() << " cut to " << size << " of " << body.size();
    }
  }

  auto negative = FieldOf(record, person, VarFormat::Binary);
  absl::big_endian::Store32(negative.data() + 2 * sizeof(int32_t),
                            static_cast<uint32_t>(-2));
  EXPECT_FALSE(decodes(record, negative));
}

}  // namespace
