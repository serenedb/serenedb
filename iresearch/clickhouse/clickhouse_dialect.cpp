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

#include "iresearch/clickhouse/clickhouse_dialect.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <iresearch/clickhouse/clickhouse_types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/database_connector/sql_writer.hpp>

namespace sdb::remote {
namespace {

bool OrdersDifferently(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
    case duckdb::LogicalTypeId::UUID:
    case duckdb::LogicalTypeId::VARCHAR:
      return true;
    case duckdb::LogicalTypeId::STRUCT:
      return absl::c_any_of(
        duckdb::StructType::GetChildTypes(type),
        [](const auto& field) { return OrdersDifferently(field.second); });
    case duckdb::LogicalTypeId::LIST:
      return OrdersDifferently(duckdb::ListType::GetChildType(type));
    case duckdb::LogicalTypeId::MAP:
      return OrdersDifferently(duckdb::MapType::KeyType(type)) ||
             OrdersDifferently(duckdb::MapType::ValueType(type));
    default:
      return false;
  }
}

bool IsText(std::string_view remote_type) noexcept {
  while (absl::ConsumePrefix(&remote_type, "Nullable(") ||
         absl::ConsumePrefix(&remote_type, "LowCardinality(")) {
  }
  return remote_type.starts_with("String") ||
         remote_type.starts_with("FixedString(");
}

}  // namespace

void ClickHouseDialect::AppendName(std::string& out,
                                   std::string_view name) const {
  AppendQuoted(out, name, '`', Escape::Backslash);
}

void ClickHouseDialect::AppendText(std::string& out,
                                   std::string_view text) const {
  AppendQuoted(out, text, '\'', Escape::Backslash);
}

bool ClickHouseDialect::AppendConstant(std::string& out,
                                       const duckdb::Value& value) const {
  if (value.IsNull()) {
    absl::StrAppend(&out, "NULL");
    return true;
  }
  const auto& type = value.type();
  switch (type.id()) {
    case duckdb::LogicalTypeId::HUGEINT:
      absl::StrAppend(&out, "toInt128('", value.ToString(), "')");
      return true;
    case duckdb::LogicalTypeId::UHUGEINT:
      absl::StrAppend(&out, "toUInt128('", value.ToString(), "')");
      return true;
    case duckdb::LogicalTypeId::DECIMAL:
      absl::StrAppend(&out, "toDecimal128('", value.ToString(), "', ",
                      duckdb::DecimalType::GetScale(type), ")");
      return true;
    case duckdb::LogicalTypeId::BLOB:
      absl::StrAppend(&out, "unhex('");
      AppendHex(out, duckdb::StringValue::Get(value));
      absl::StrAppend(&out, "')");
      return true;
    case duckdb::LogicalTypeId::VARCHAR:
      AppendText(out, duckdb::StringValue::Get(value));
      return true;
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
      return false;
    default:
      if (!type.IsNumeric() && type.id() != duckdb::LogicalTypeId::BOOLEAN) {
        return false;
      }
      absl::StrAppend(&out, value.ToSQLString());
      return true;
  }
}

void ClickHouseDialect::AppendField(std::string& out, std::string_view parent,
                                    std::string_view name) const {
  absl::StrAppend(&out, "tupleElement(", parent, ", ");
  AppendText(out, name);
  absl::StrAppend(&out, ")");
}

void ClickHouseDialect::AppendType(std::string& out,
                                   const duckdb::LogicalType& type) const {
  absl::StrAppend(&out, ClickHouseTypeName(type, true));
}

bool ClickHouseDialect::AppendOrder(std::string& out, std::string_view column,
                                    const duckdb::LogicalType& type,
                                    std::string_view remote_type,
                                    duckdb::OrderType order,
                                    duckdb::OrderByNullType nulls) const {
  const bool descending = order == duckdb::OrderType::DESCENDING;
  const bool nulls_first = nulls == duckdb::OrderByNullType::NULLS_FIRST;
  const std::string_view direction = descending ? " DESC" : " ASC";
  const auto append = [&](std::string_view before, std::string_view after) {
    absl::StrAppend(&out, before, column, after, direction,
                    nulls_first ? " NULLS FIRST" : " NULLS LAST");
  };
  switch (type.id()) {
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
      if (descending != nulls_first) {
        append("isNaN(", ")");
        absl::StrAppend(&out, ", ");
      }
      append("", "");
      return true;
    case duckdb::LogicalTypeId::VARCHAR:
      if (IsText(remote_type)) {
        append("", "");
      } else {
        append("toString(", ")");
      }
      return true;
    case duckdb::LogicalTypeId::UUID:
      append("toString(", ")");
      return true;
    case duckdb::LogicalTypeId::STRUCT:
    case duckdb::LogicalTypeId::LIST:
    case duckdb::LogicalTypeId::MAP:
      if (OrdersDifferently(type)) {
        return false;
      }
      [[fallthrough]];
    default:
      append("", "");
      return true;
  }
}

std::string ClickHouseName(std::string_view name) {
  std::string out;
  kClickHouseDialect.AppendName(out, name);
  return out;
}

std::string ClickHouseText(std::string_view text) {
  std::string out;
  kClickHouseDialect.AppendText(out, text);
  return out;
}

}  // namespace sdb::remote
