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

#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <memory>
#include <string>
#include <utility>

#include "connector/file_manifest.h"
#include "gtest/gtest.h"

namespace {

using namespace sdb;

duckdb::MultiFileColumnDefinition Column(const std::string& name, int32_t field,
                                         const duckdb::Value& value) {
  duckdb::MultiFileColumnDefinition column{name, value.type()};
  column.identifier = duckdb::Value::INTEGER(field);
  column.default_expression = duckdb::ConstantExpression::FromValue(value);
  return column;
}

search::FileManifest IcebergManifest() {
  search::FileManifest manifest;
  manifest.version = 42;
  auto& file = manifest.entries[3];
  file.file_id = 3;
  file.path = "s3://bucket/docs/data/a.parquet";
  file.size = 629;
  file.partition_constants.emplace(1,
                                   duckdb::Value::DATE(duckdb::date_t{20000}));
  file.partition_constants.emplace(2,
                                   duckdb::Value{duckdb::LogicalType::VARCHAR});

  const auto place_type = duckdb::LogicalType::STRUCT(
    {{duckdb::Identifier{"city"}, duckdb::LogicalType::VARCHAR},
     {duckdb::Identifier{"floor"}, duckdb::LogicalType::INTEGER}});
  auto place = Column("place", 3, duckdb::Value{place_type});
  place.children = {
    Column("city", 4, duckdb::Value{duckdb::LogicalType::VARCHAR}),
    Column("floor", 5, duckdb::Value::INTEGER(1))};
  auto tags =
    Column("tags", 6,
           duckdb::Value{duckdb::LogicalType::MAP(
             duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT)});
  tags.children = {
    duckdb::MultiFileColumnDefinition{"key", duckdb::LogicalType::VARCHAR},
    Column("value", 8, duckdb::Value{duckdb::LogicalType::BIGINT})};
  auto& table = manifest.table;
  table.columns = {
    Column("day", 1, duckdb::Value{duckdb::LogicalType::DATE}),
    Column("level", 9, duckdb::Value::INTEGER(7)),
    Column("price", 10, duckdb::Value::DECIMAL(int64_t{125}, 10, 2)),
    Column("since", 11,
           duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{1000000})),
    std::move(place),
    std::move(tags)};
  table.former_columns = {
    Column("note", 2, duckdb::Value{duckdb::LogicalType::VARCHAR})};
  auto& mapping = table.name_mappings.emplace_back();
  mapping.field_id = 1;
  mapping.field_mapping_indexes.emplace("day", 1);
  return manifest;
}

search::FileManifest Stored(const search::FileManifest& manifest) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer out{stream};
  manifest.Write(out);
  stream.Rewind();
  duckdb::BinaryDeserializer in{stream};
  return *search::FileManifest::Read(in);
}

TEST(FileManifestTest, a_stored_manifest_is_equal) {
  const auto manifest = IcebergManifest();
  EXPECT_EQ(Stored(manifest), manifest);
  EXPECT_EQ(Stored({}), search::FileManifest{});
}

TEST(FileManifestTest, a_changed_column_makes_it_different) {
  const auto manifest = IcebergManifest();
  auto changed = manifest;
  changed.table.columns[1].identifier = duckdb::Value::INTEGER(12);
  EXPECT_NE(changed, manifest);
  changed = manifest;
  changed.table.columns[1].default_expression =
    duckdb::ConstantExpression::FromValue(duckdb::Value::INTEGER(8));
  EXPECT_NE(changed, manifest);
  changed = manifest;
  changed.table.columns[4].children.pop_back();
  EXPECT_NE(changed, manifest);
}

}  // namespace
