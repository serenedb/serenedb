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

#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/remote/iceberg/constants.hpp"
#include "server/remote/iceberg/metadata/type.hpp"

namespace {

using duckdb::IcebergTypeHelper;
using duckdb::LogicalType;

struct NamedType {
  std::string_view name;
  LogicalType type;
};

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
  };
  for (const auto& [name, type] : types) {
    SCOPED_TRACE(name);
    EXPECT_EQ(IcebergTypeHelper::LogicalTypeToIcebergType(type), name);
    EXPECT_EQ(IcebergTypeHelper::IcebergTypeToLogicalType(name), type);
  }
}

TEST(IcebergTypeTest, OtherSpellingsAreRead) {
  const auto standard =
    LogicalType::GEOMETRY(duckdb::IcebergConstants::DefaultGeometryCRS);
  const NamedType types[] = {
    {.name = "fixed[16]", .type = LogicalType::BLOB},
    {.name = "decimal(9,2)", .type = LogicalType::DECIMAL(9, 2)},
    {.name = "geometry", .type = standard},
    {.name = "geometry(ogc:crs84)", .type = standard},
    {.name = "geometry(OGC:CRS84)", .type = standard},
  };
  for (const auto& [name, type] : types) {
    SCOPED_TRACE(name);
    EXPECT_EQ(IcebergTypeHelper::IcebergTypeToLogicalType(name), type);
  }
}

TEST(IcebergTypeTest, TypesWithoutACounterpartAreWrittenAsAnother) {
  EXPECT_EQ(IcebergTypeHelper::LogicalTypeToIcebergType(LogicalType::HUGEINT),
            "decimal(38, 0)");
  EXPECT_EQ(
    IcebergTypeHelper::LogicalTypeToIcebergType(LogicalType::GEOMETRY()),
    "geometry(ogc:crs84)");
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
  for (const std::string_view name :
       {"", "Int", "geography", "geography(OGC:CRS84)", "tinyint"}) {
    SCOPED_TRACE(name);
    EXPECT_THROW(IcebergTypeHelper::IcebergTypeToLogicalType(name),
                 irs::FeatureNotSupported);
  }
  for (const std::string_view name :
       {"geometry(", "geometry OGC:CRS84", "decimal", "decimal(39, 0)",
        "decimal(5, 6)", "decimal(0, 0)", "decimal(a, b)"}) {
    SCOPED_TRACE(name);
    EXPECT_THROW(IcebergTypeHelper::IcebergTypeToLogicalType(name),
                 irs::BadCopyFileFormat);
  }
}

}  // namespace
