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

#include <string>
#include <string_view>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/remote/iceberg/metadata/type.hpp"

namespace {

using duckdb::IcebergTypeHelper;
using duckdb::LogicalType;

struct NamedType {
  std::string_view name;
  LogicalType type;
};

LogicalType Globe(std::string_view crs) {
  return duckdb::GeoType::WithCRS(LogicalType::GEOGRAPHY(),
                                  duckdb::CoordinateReferenceSystem{crs});
}

TEST(IcebergTypeTest, APrimitiveTypeKeepsItsName) {
  const NamedType types[] = {
    {.name = "boolean", .type = LogicalType::BOOLEAN},
    {.name = "int", .type = LogicalType::INTEGER},
    {.name = "long", .type = LogicalType::BIGINT},
    {.name = "float", .type = LogicalType::FLOAT},
    {.name = "double", .type = LogicalType::DOUBLE},
    {.name = "date", .type = LogicalType::DATE},
    {.name = "time", .type = LogicalType::TIME},
    {.name = "timestamp", .type = LogicalType::TIMESTAMP},
    {.name = "timestamptz", .type = LogicalType::TIMESTAMP_TZ},
    {.name = "timestamp_ns", .type = LogicalType::TIMESTAMP_NS},
    {.name = "timestamptz_ns", .type = LogicalType::TIMESTAMP_TZ_NS},
    {.name = "string", .type = LogicalType::VARCHAR},
    {.name = "uuid", .type = LogicalType::UUID},
    {.name = "binary", .type = LogicalType::BLOB},
    {.name = "variant", .type = LogicalType::VARIANT()},
    {.name = "unknown", .type = LogicalType::SQLNULL},
    {.name = "decimal(18, 3)", .type = LogicalType::DECIMAL(18, 3)},
    {.name = "geometry(EPSG:3857)", .type = LogicalType::GEOMETRY("EPSG:3857")},
    {.name = "geometry(srid:0)", .type = LogicalType::GEOMETRY()},
    {.name = "geometry", .type = LogicalType::GEOMETRY("OGC:CRS84")},
    {.name = "geography", .type = Globe("OGC:CRS84")},
    {.name = "geography(EPSG:4267, spherical)", .type = Globe("EPSG:4267")},
  };
  for (const auto& [name, type] : types) {
    SCOPED_TRACE(name);
    EXPECT_EQ(IcebergTypeHelper::LogicalTypeToIcebergType(type), name);
    EXPECT_EQ(IcebergTypeHelper::IcebergTypeToLogicalType(name), type);
  }
}

TEST(IcebergTypeTest, OtherSpellingsAreRead) {
  const auto standard = LogicalType::GEOMETRY("OGC:CRS84");
  const auto globe = Globe("OGC:CRS84");
  const NamedType types[] = {
    {.name = "fixed[16]", .type = LogicalType::BLOB},
    {.name = "decimal(9,2)", .type = LogicalType::DECIMAL(9, 2)},
    {.name = "geometry(ogc:crs84)", .type = standard},
    {.name = "geometry(OGC:CRS84)", .type = standard},
    {.name = "geometry('EPSG:3857')",
     .type = LogicalType::GEOMETRY("EPSG:3857")},
    {.name = "geography(OGC:CRS84)", .type = globe},
    {.name = "geography(OGC:CRS84, vincenty)", .type = globe},
  };
  for (const auto& [name, type] : types) {
    SCOPED_TRACE(name);
    EXPECT_EQ(IcebergTypeHelper::IcebergTypeToLogicalType(name), type);
  }
}

TEST(IcebergTypeTest, TypesWithoutACounterpartAreWrittenAsAnother) {
  EXPECT_EQ(IcebergTypeHelper::LogicalTypeToIcebergType(LogicalType::HUGEINT),
            "decimal(38, 0)");
}

TEST(IcebergTypeTest, ADefinitionIsAPropertyOfTheTable) {
  const std::string definition =
    R"({"type":"EngineeringCRS","name":"Harbour","datum":{"name":"Pier 1"}})";
  const auto harbour = LogicalType::GEOMETRY(definition);
  duckdb::IcebergProperties properties;
  IcebergTypeHelper::DefineType(harbour, properties);
  ASSERT_EQ(properties.size(), 1);
  EXPECT_EQ(properties.begin()->second, definition);
  const auto name = IcebergTypeHelper::LogicalTypeToIcebergType(harbour);
  EXPECT_EQ(name,
            absl::StrCat("geometry(projjson:", properties.begin()->first, ")"));
  EXPECT_EQ(IcebergTypeHelper::IcebergTypeToLogicalType(name, properties),
            harbour);
  EXPECT_NE(IcebergTypeHelper::IcebergTypeToLogicalType(name), harbour);

  duckdb::IcebergProperties none;
  IcebergTypeHelper::DefineType(LogicalType::GEOMETRY("EPSG:3857"), none);
  IcebergTypeHelper::DefineType(LogicalType::GEOGRAPHY(), none);
  IcebergTypeHelper::DefineType(LogicalType::BLOB, none);
  EXPECT_TRUE(none.empty());
}

TEST(IcebergTypeTest, NestedTypesHaveTheNameOfTheirKind) {
  EXPECT_EQ(IcebergTypeHelper::LogicalTypeToIcebergType(
              LogicalType::STRUCT({{"a", LogicalType::INTEGER}})),
            "struct");
  EXPECT_EQ(IcebergTypeHelper::LogicalTypeToIcebergType(
              LogicalType::LIST(LogicalType::INTEGER)),
            "list");
  EXPECT_EQ(IcebergTypeHelper::LogicalTypeToIcebergType(
              LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER)),
            "map");
}

TEST(IcebergTypeTest, UnknownTypesAreRefused) {
  const LogicalType refused[] = {LogicalType::JSON(), LogicalType::INTERVAL,
                                 LogicalType::UBIGINT};
  for (const auto& type : refused) {
    EXPECT_THROW(IcebergTypeHelper::LogicalTypeToIcebergType(type),
                 irs::FeatureNotSupported);
  }
  for (const std::string_view name : {"", "Int", "tinyint"}) {
    SCOPED_TRACE(name);
    EXPECT_THROW(IcebergTypeHelper::IcebergTypeToLogicalType(name),
                 irs::FeatureNotSupported);
  }
  for (const std::string_view name :
       {"geometry(", "geometry OGC:CRS84", "geography()",
        "geography(OGC:CRS84, flat)", "decimal", "decimal(39, 0)",
        "decimal(5, 6)", "decimal(0, 0)", "decimal(a, b)"}) {
    SCOPED_TRACE(name);
    EXPECT_THROW(IcebergTypeHelper::IcebergTypeToLogicalType(name),
                 irs::BadCopyFileFormat);
  }
}

}  // namespace
