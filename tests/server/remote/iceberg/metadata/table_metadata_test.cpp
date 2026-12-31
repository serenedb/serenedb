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

#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "server/remote/iceberg/metadata/column_definition.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"

namespace {

using duckdb::LogicalType;

std::shared_ptr<duckdb::IcebergTableSchema> MakeSchema(int32_t schema_id,
                                                       int32_t field_id,
                                                       LogicalType type) {
  auto column = std::make_unique<duckdb::IcebergColumnDefinition>();
  column->id = field_id;
  column->required = false;
  column->name = "f" + std::to_string(field_id);
  column->type = std::move(type);
  auto schema = std::make_shared<duckdb::IcebergTableSchema>();
  schema->schema_id = schema_id;
  schema->last_column_id = field_id;
  schema->columns.push_back(std::move(column));
  return schema;
}

TEST(IcebergTableMetadataSchemasTest, ADroppedColumnHasItsLastType) {
  constexpr int32_t kPrice = 7;
  constexpr int32_t kVersions = 16;
  duckdb::IcebergTableMetadataSchemas schemas;
  for (int32_t id = 0; id < kVersions; ++id) {
    schemas.AddSchemaOrGetExisting(
      MakeSchema(id, kPrice, LogicalType::DECIMAL(10 + id, 2)));
  }
  schemas.AddSchemaOrGetExisting(
    MakeSchema(kVersions, kPrice + 1, LogicalType::BIGINT));

  const auto price = schemas.FindColumnByFieldId(kPrice);
  ASSERT_TRUE(price);
  EXPECT_EQ(price->type, LogicalType::DECIMAL(10 + kVersions - 1, 2));
  EXPECT_FALSE(schemas.FindColumnByFieldId(kPrice + 2));
}

}  // namespace
