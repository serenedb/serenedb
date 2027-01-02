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

#include "server/remote/adbc/dialect.hpp"

#include <absl/strings/str_cat.h>

#include <string>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"

namespace sdb::remote {
namespace {

bool AppendConstant(std::string&, const duckdb::Value&) { return false; }

bool AppendOrder(std::string&, const SqlOrder&) { return false; }

bool Pushes(const duckdb::ClientContext&) { return false; }

duckdb::LogicalType StoredType(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
    case duckdb::LogicalTypeId::DECIMAL:
    case duckdb::LogicalTypeId::VARCHAR:
    case duckdb::LogicalTypeId::BLOB:
    case duckdb::LogicalTypeId::DATE:
    case duckdb::LogicalTypeId::TIME:
    case duckdb::LogicalTypeId::TIMESTAMP:
    case duckdb::LogicalTypeId::TIMESTAMP_TZ:
      return duckdb::LogicalType{type.id() == duckdb::LogicalTypeId::DECIMAL
                                   ? type
                                   : duckdb::LogicalType{type.id()}};
    case duckdb::LogicalTypeId::TINYINT:
    case duckdb::LogicalTypeId::UTINYINT:
      return duckdb::LogicalType::SMALLINT;
    case duckdb::LogicalTypeId::USMALLINT:
      return duckdb::LogicalType::INTEGER;
    case duckdb::LogicalTypeId::UINTEGER:
      return duckdb::LogicalType::BIGINT;
    default:
      return duckdb::LogicalType::VARCHAR;
  }
}

std::string TypeName(const duckdb::LogicalType& type, bool nullable) {
  const auto stored = StoredType(type);
  const auto name = [&] -> std::string {
    switch (stored.id()) {
      case duckdb::LogicalTypeId::BOOLEAN:
        return "BOOLEAN";
      case duckdb::LogicalTypeId::SMALLINT:
        return "SMALLINT";
      case duckdb::LogicalTypeId::INTEGER:
        return "INTEGER";
      case duckdb::LogicalTypeId::BIGINT:
        return "BIGINT";
      case duckdb::LogicalTypeId::FLOAT:
        return "REAL";
      case duckdb::LogicalTypeId::DOUBLE:
        return "DOUBLE PRECISION";
      case duckdb::LogicalTypeId::DECIMAL:
        return absl::StrCat("DECIMAL(", duckdb::DecimalType::GetWidth(stored),
                            ", ", duckdb::DecimalType::GetScale(stored), ")");
      case duckdb::LogicalTypeId::BLOB:
        return "BLOB";
      case duckdb::LogicalTypeId::DATE:
        return "DATE";
      case duckdb::LogicalTypeId::TIME:
        return "TIME";
      case duckdb::LogicalTypeId::TIMESTAMP:
        return "TIMESTAMP";
      case duckdb::LogicalTypeId::TIMESTAMP_TZ:
        return "TIMESTAMP WITH TIME ZONE";
      default:
        return "TEXT";
    }
  }();
  return nullable ? name : absl::StrCat(name, " NOT NULL");
}

}  // namespace

constinit const SqlDialect kAdbcDialect{
  .append_constant = AppendConstant,
  .append_order = AppendOrder,
  .pushes_filters = Pushes,
  .pushes_order = Pushes,
  .stored_type = StoredType,
  .type_name = TypeName,
  .syntax =
    {
      .serials = false,
      .types = false,
    },
};

}  // namespace sdb::remote
