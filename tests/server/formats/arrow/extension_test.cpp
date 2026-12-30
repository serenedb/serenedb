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

#include <array>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/schema_util.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/formats/arrow/to_arrow_schema.hpp"
#include "server/formats/arrow/wrapper.hpp"

namespace sdb {
namespace {

using duckdb::ArrowFormatVersion;
using duckdb::ArrowOffsetSize;
using duckdb::LogicalType;
using duckdb::Value;

duckdb::ArrowSchemaWrapper Field(std::string format, std::string_view name,
                                 std::string_view details,
                                 size_t children = 0) {
  duckdb::ArrowSchemaWrapper field;
  duckdb::ArrowSchemaInitOwned(
    *field.get(), std::move(format), "c", children, ARROW_FLAG_NULLABLE,
    duckdb::ArrowMetadataEncode(duckdb::ArrowMetadataPairs{
      {"ARROW:extension:name", std::string{name}},
      {"ARROW:extension:metadata", std::string{details}},
    }));
  return field;
}

LogicalType TypeOf(duckdb::ArrowSchemaWrapper field) {
  return duckdb::ArrowType::GetArrowLogicalType(*field.get())
    ->GetDuckType(true);
}

std::vector<Value> RoundTrip(const LogicalType& type,
                             const std::vector<Value>& rows,
                             const duckdb::ClientProperties& options,
                             std::string& format) {
  const std::vector types{type};
  const duckdb::Identifier names[] = {"c"};
  auto schema = duckdb::ToArrowSchema(types, names, options);
  format = schema->children[0]->format;

  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  for (size_t row = 0; row != rows.size(); ++row) {
    chunk.data[0].SetValue(row, rows[row]);
  }
  chunk.SetChildCardinality(rows.size());
  duckdb::ArrowAppender appender{types, rows.size(), options};
  appender.Append(chunk, 0, 1);
  appender.Append(chunk, 1, rows.size());
  auto chunk_array = std::make_shared<duckdb::ArrowArrayWrapper>();
  chunk_array->arrow_array = appender.Finalize();

  const auto arrow_type =
    duckdb::ArrowType::GetArrowLogicalType(*schema->children[0]);
  EXPECT_EQ(type, arrow_type->GetDuckType(true));
  duckdb::ArrowArrayScanState state;
  state.owned_data = chunk_array;
  duckdb::Vector vector{type};
  auto& array = *chunk_array->arrow_array.children[0];
  duckdb::ArrowToDuckDBConversion::SetValidityMask(vector, array, 0,
                                                   rows.size(), 0, -1);
  duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDB(
    vector, array, 0, state, rows.size(), *arrow_type);
  duckdb::FlatVector::SetSize(vector, duckdb::count_t(rows.size()));
  std::vector<Value> result;
  for (size_t row = 0; row != rows.size(); ++row) {
    result.push_back(vector.GetValue(row));
  }
  return result;
}

TEST(ArrowExtensionTest, values_come_back_as_their_own_type) {
  const Value geometry =
    Value{"POINT (1 2)"}.DefaultCastAs(LogicalType::GEOMETRY());
  const Value line =
    Value{"LINESTRING (0 0, 1 1, 2 1)"}.DefaultCastAs(LogicalType::GEOMETRY());
  struct Case {
    LogicalType type;
    std::vector<Value> values;
    std::string_view format;
  };
  const Case cases[] = {
    {LogicalType::BOOLEAN, {Value::BOOLEAN(true), Value::BOOLEAN(false)}, "c"},
    {LogicalType::UUID,
     {Value::UUID("00112233-4455-6677-8899-aabbccddeeff"),
      Value::UUID("ffffffff-4455-6677-8899-aabbccddeeff")},
     "w:16"},
    {LogicalType::HUGEINT,
     {Value::HUGEINT(-1),
      Value::HUGEINT(duckdb::NumericLimits<duckdb::hugeint_t>::Maximum())},
     "w:16"},
    {LogicalType::UHUGEINT,
     {Value::UHUGEINT(7),
      Value::UHUGEINT(duckdb::NumericLimits<duckdb::uhugeint_t>::Maximum())},
     "w:16"},
    {LogicalType::BIT, {Value::BIT("1010"), Value::BIT("1")}, ""},
    {LogicalType::JSON(),
     {Value{"{\"a\": 1}"}.DefaultCastAs(LogicalType::JSON()),
      Value{"[]"}.DefaultCastAs(LogicalType::JSON())},
     ""},
    {LogicalType::GEOMETRY(), {geometry, line}, ""},
    {LogicalType::LIST(LogicalType::BOOLEAN),
     {Value::LIST({Value::BOOLEAN(true), Value{LogicalType::BOOLEAN}}),
      Value::LIST({Value::BOOLEAN(false)})},
     ""},
  };
  for (const auto version : {ArrowFormatVersion::V1_0, ArrowFormatVersion::V1_4,
                             ArrowFormatVersion::V1_5}) {
    for (const auto offsets :
         {ArrowOffsetSize::REGULAR, ArrowOffsetSize::LARGE}) {
      const duckdb::ClientProperties options{
        .arrow_offset_size = offsets,
        .arrow_lossless_conversion = true,
        .arrow_output_version = version,
      };
      for (const auto& [type, values, format] : cases) {
        SCOPED_TRACE(type.ToString());
        const std::vector rows{values[0], Value{type}, values[1]};
        std::string written;
        const auto read = RoundTrip(type, rows, options, written);
        if (!format.empty()) {
          EXPECT_EQ(format, written);
        }
        for (size_t row = 0; row != rows.size(); ++row) {
          EXPECT_TRUE(Value::NotDistinctFrom(rows[row], read[row]))
            << rows[row].ToString() << " became " << read[row].ToString();
        }
      }
    }
  }
}

TEST(ArrowExtensionTest, the_metadata_names_the_type) {
  EXPECT_EQ(LogicalType::UUID, TypeOf(Field("w:16", "arrow.uuid", "")));
  EXPECT_EQ(LogicalType::BOOLEAN, TypeOf(Field("c", "arrow.bool8", "")));
  EXPECT_EQ(LogicalType::JSON(), TypeOf(Field("vu", "arrow.json", "")));
  EXPECT_EQ(LogicalType::GEOMETRY(),
            TypeOf(Field("Z", "geoarrow.wkb", R"({"edges": "planar"})")));
  EXPECT_EQ(LogicalType::GEOGRAPHY(),
            TypeOf(Field("z", "geoarrow.wkb", R"({"edges": "spherical"})")));
  const auto ours = [](std::string_view type) {
    return absl::StrCat(R"({"type_name": ")", type,
                        R"(", "vendor_name": "DuckDB"})");
  };
  EXPECT_EQ(LogicalType::UHUGEINT,
            TypeOf(Field("w:16", "arrow.opaque", ours("uhugeint"))));
  EXPECT_EQ(LogicalType::BIGNUM,
            TypeOf(Field("z", "arrow.opaque", ours("bignum"))));
}

TEST(ArrowExtensionTest, unknown_extensions_have_the_type_of_their_values) {
  EXPECT_EQ(LogicalType::VARCHAR, TypeOf(Field("u", "acme.name", "")));
  EXPECT_EQ(LogicalType::VARCHAR, TypeOf(Field("u", "hugeint", "")));
  EXPECT_EQ(LogicalType::BLOB,
            TypeOf(Field("z", "arrow.opaque",
                         R"({"type_name": "bit", "vendor_name": "Acme"})")));
  EXPECT_THROW(TypeOf(Field("z", "arrow.opaque", "nonsense")),
               duckdb::SerializationException);
}

TEST(ArrowExtensionTest, values_of_another_format_are_refused) {
  EXPECT_THROW(TypeOf(Field("z", "arrow.uuid", "")),
               duckdb::InvalidInputException);
  EXPECT_THROW(TypeOf(Field("w:8", "arrow.uuid", "")),
               duckdb::InvalidInputException);
  EXPECT_THROW(TypeOf(Field("b", "arrow.bool8", "")),
               duckdb::InvalidInputException);
  EXPECT_THROW(TypeOf(Field("z", "arrow.json", "")),
               duckdb::InvalidInputException);
  EXPECT_THROW(TypeOf(Field("u", "geoarrow.wkb", "")),
               duckdb::InvalidInputException);
}

TEST(ArrowExtensionTest, a_collection_is_a_list_of_shapes) {
  const auto collection = [](std::string format) {
    auto field = Field(std::move(format), "geoarrow.geometrycollection", "", 1);
    auto& shapes = *field->children[0];
    duckdb::ArrowSchemaInitOwned(shapes, "+ud:1", "shapes", 1);
    auto& points = *shapes.children[0];
    duckdb::ArrowSchemaInitOwned(points, "+s", "1", 2);
    duckdb::ArrowSchemaInitOwned(*points.children[0], "g", "x", 0);
    duckdb::ArrowSchemaInitOwned(*points.children[1], "g", "y", 0);
    return field;
  };
  EXPECT_EQ(LogicalType::GEOMETRY(), TypeOf(collection("+l")));
  EXPECT_THROW(TypeOf(collection("+s")), irs::SqlException);
}

TEST(ArrowExtensionTest, the_parts_of_a_variant_are_found_by_name) {
  const auto variant =
    [](std::vector<std::pair<std::string, std::string>> parts) {
      auto field = Field("+s", "arrow.parquet.variant", "", parts.size());
      for (size_t i = 0; i != parts.size(); ++i) {
        duckdb::ArrowSchemaInitOwned(*field->children[i], parts[i].second,
                                     parts[i].first, 0);
      }
      return field;
    };
  EXPECT_EQ(LogicalType::VARIANT(),
            TypeOf(variant({{"metadata", "z"}, {"value", "vz"}})));
  auto reversed = variant({{"value", "Z"}, {"metadata", "z"}});
  EXPECT_EQ(
    duckdb::ArrowStorage::VALUE_FIRST,
    duckdb::ArrowType::GetArrowLogicalType(*reversed.get())->GetStorage());
  EXPECT_THROW(TypeOf(variant({{"metadata", "z"}})),
               duckdb::InvalidInputException);
  EXPECT_THROW(TypeOf(variant({{"metadata", "z"}, {"metadata", "z"}})),
               duckdb::InvalidInputException);
  EXPECT_THROW(TypeOf(variant({{"metadata", "z"}, {"other", "z"}})),
               duckdb::InvalidInputException);
  EXPECT_THROW(TypeOf(variant({{"metadata", "z"}, {"value", "u"}})),
               duckdb::InvalidInputException);
  EXPECT_THROW(
    TypeOf(variant({{"metadata", "z"}, {"value", "z"}, {"typed_value", "i"}})),
    duckdb::NotImplementedException);
}

}  // namespace
}  // namespace sdb
