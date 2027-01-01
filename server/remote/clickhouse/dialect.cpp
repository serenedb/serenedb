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

#include "server/remote/clickhouse/dialect.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "server/remote/clickhouse/types.hpp"
#include "server/remote/sql/writer.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::remote {
namespace {

bool OrdersDifferently(const duckdb::LogicalType& type) {
  return duckdb::TypeVisitor::Contains(type,
                                       [](const duckdb::LogicalType& part) {
                                         switch (part.id()) {
                                           case duckdb::LogicalTypeId::FLOAT:
                                           case duckdb::LogicalTypeId::DOUBLE:
                                           case duckdb::LogicalTypeId::UUID:
                                           case duckdb::LogicalTypeId::VARCHAR:
                                             return true;
                                           default:
                                             return false;
                                         }
                                       });
}

bool IsText(std::string_view remote_type) noexcept {
  while (absl::ConsumePrefix(&remote_type, "Nullable(") ||
         absl::ConsumePrefix(&remote_type, "LowCardinality(")) {
  }
  return remote_type.starts_with("String") ||
         remote_type.starts_with("FixedString(");
}

bool AppendConstant(std::string& out, const duckdb::Value& value) {
  if (value.IsNull()) {
    out += "NULL";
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
      absl::StrAppend(&out, "unhex('",
                      absl::BytesToHexString(duckdb::StringValue::Get(value)),
                      "')");
      return true;
    case duckdb::LogicalTypeId::VARCHAR:
      AppendText(kClickHouseDialect, out, duckdb::StringValue::Get(value));
      return true;
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
      return false;
    default:
      if (!type.IsNumeric() && type.id() != duckdb::LogicalTypeId::BOOLEAN) {
        return false;
      }
      out += value.ToSQLString();
      return true;
  }
}

void AppendField(std::string& out, std::string_view parent,
                 std::string_view name) {
  absl::StrAppend(&out, "tupleElement(", parent, ", ");
  AppendText(kClickHouseDialect, out, name);
  out += ')';
}

bool AppendOrder(std::string& out, const SqlOrder& order) {
  const auto append = [&](std::string_view before, std::string_view after) {
    absl::StrAppend(&out, before, order.column, after,
                    duckdb::OrderSuffix(order.direction),
                    duckdb::OrderSuffix(order.nulls));
  };
  switch (order.type.id()) {
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
      if ((order.direction == duckdb::OrderType::DESCENDING) !=
          (order.nulls == duckdb::OrderByNullType::NULLS_FIRST)) {
        append("isNaN(", ")");
        out += ", ";
      }
      append("", "");
      return true;
    case duckdb::LogicalTypeId::VARCHAR:
      if (IsText(order.remote_type)) {
        append("", "");
      } else {
        append("toString(", ")");
      }
      return true;
    case duckdb::LogicalTypeId::UUID:
      append("toString(", ")");
      return true;
    default:
      if (OrdersDifferently(order.type)) {
        return false;
      }
      append("", "");
      return true;
  }
}

}  // namespace

constinit const SqlDialect kClickHouseDialect{
  .name_quote = '`',
  .escape = Escape::Backslash,
  .nests_everything = true,
  .no_column = "false",
  .append_constant = AppendConstant,
  .append_field = AppendField,
  .append_order = AppendOrder,
  .pushes_filters =
    duckdb::Settings::Get<duckdb::ChExperimentalFilterPushdownSetting,
                          duckdb::ClientContext>,
  .pushes_order = duckdb::Settings::Get<duckdb::ChOrderPushdownSetting,
                                        duckdb::ClientContext>,
  .stored_type = ClickHouseStoredType,
  .type_name = ClickHouseTypeName,
  .syntax =
    {
      .schema = "DATABASE",
      .stored = " MATERIALIZED ",
      .stored_end = "",
      .computed = " ALIAS ",
      .computed_end = "",
      .security_invoker = " SQL SECURITY INVOKER",
      .change_column = "MODIFY COLUMN ",
      .set_type = " ",
      .set_default = " DEFAULT ",
      .drop_default = " REMOVE DEFAULT",
      .engine = " ENGINE = MergeTree",
      .integer_division = "",
      .literal = ClickHouseLiteral,
      .constraints = false,
      .conversions = false,
      .cascades = false,
      .serials = false,
      .indexes = false,
      .types = false,
      .replaces_tables = true,
      .conditional_views = true,
      .renames_by_path = true,
      .comments_by_alter = true,
    },
};

}  // namespace sdb::remote
