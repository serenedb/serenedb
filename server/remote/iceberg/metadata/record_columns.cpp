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

#include "server/remote/iceberg/metadata/record_columns.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace sdb::remote {

std::unique_ptr<duckdb::IcebergColumnDefinition> NewColumn(std::string name,
                                                           int32_t id,
                                                           bool required) {
  auto column = std::make_unique<duckdb::IcebergColumnDefinition>();
  column->name = std::move(name);
  column->id = id;
  column->required = required;
  return column;
}

void SetStruct(
  duckdb::IcebergColumnDefinition& column,
  std::vector<std::unique_ptr<duckdb::IcebergColumnDefinition>> fields) {
  for (auto& field : fields) {
    column.AddChild(std::move(field));
  }
  column.type = duckdb::LogicalTypeId::STRUCT;
  column.RewriteType();
}

void ThrowNull(const char* column) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("required field '", column, "' is NULL!"));
}

void ThrowNegative(const char* column) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("manifest_file field '", column, "' cannot be negative"));
}

void ThrowNullElement(const char* column) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("'", column, "' list contains NULL"));
}

void ThrowNullOfKey(const char* column, int32_t key) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("'", column, "' map's value for key '", key, "' is NULL"));
}

}  // namespace sdb::remote
