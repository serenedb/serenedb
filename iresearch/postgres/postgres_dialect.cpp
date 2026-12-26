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

#include "iresearch/postgres/postgres_dialect.hpp"

#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cmath>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/pg/serialize.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/tid.hpp>
#include <iresearch/postgres/postgres_types.hpp>

namespace sdb::remote {
namespace {

constexpr int64_t kMaxRowId = (int64_t{1} << 48) - 1;

bool AppendRowId(std::string& out, const duckdb::Value& value) {
  const auto number = value.DefaultTryCastAs(duckdb::LogicalType::BIGINT);
  if (!number || number->IsNull()) {
    return false;
  }
  const auto row_id =
    std::clamp(duckdb::BigIntValue::Get(*number), int64_t{0}, kMaxRowId);
  char text[irs::pg::kTidBufferSize];
  absl::StrAppend(&out, "'",
                  std::string_view{text, irs::pg::WriteTid(row_id, text)},
                  "'::tid");
  return true;
}

std::string TextOf(const duckdb::Value& value) {
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  duckdb::DataChunk row;
  row.Initialize(allocator, {value.type()}, 1);
  row.data.front().SetValue(0, value);
  row.SetChildCardinality(1);
  duckdb::DataChunk text;
  text.Initialize(allocator, {duckdb::LogicalType::VARCHAR}, 1);
  irs::pg::SerializationContext context;
  context.extra_float_digits = 1;
  irs::pg::RenderText(context, row, text);
  return text.data.front().GetValue(0).GetValue<std::string>();
}

bool AppendConstant(std::string& out, const duckdb::Value& value) {
  if (value.IsNull()) {
    out += "NULL";
    return true;
  }
  switch (value.type().id()) {
    case duckdb::LogicalTypeId::DOUBLE:
      if (const auto number = duckdb::DoubleValue::Get(value);
          !std::isfinite(number) || (number == 0 && std::signbit(number))) {
        absl::StrAppend(&out,
                        std::isnan(number)  ? "'nan'"
                        : number == 0       ? "'-0'"
                        : number < 0        ? "'-inf'"
                                            : "'inf'",
                        "::DOUBLE PRECISION");
        return true;
      }
      break;
    case duckdb::LogicalTypeId::FLOAT:
      absl::StrAppend(&out, "'", value.ToString(), "'::REAL");
      return true;
    case duckdb::LogicalTypeId::BLOB:
      absl::StrAppend(&out, "'\\x",
                      absl::BytesToHexString(duckdb::StringValue::Get(value)),
                      "'::BYTEA");
      return true;
    case duckdb::LogicalTypeId::VARCHAR:
      AppendText(kPostgresDialect, out, duckdb::StringValue::Get(value));
      return true;
    default:
      break;
  }
  if (irs::pg::IsMoney(value.type())) {
    absl::StrAppend(&out, value.ToSQLString(), "::money");
  } else if (value.type().id() == duckdb::LogicalTypeId::BOOLEAN ||
             (value.type().IsNumeric() && !value.type().IsNamed())) {
    out += value.ToSQLString();
  } else {
    AppendText(kPostgresDialect, out, TextOf(value));
  }
  return true;
}

void AppendField(std::string& out, std::string_view parent,
                 std::string_view name) {
  absl::StrAppend(&out, "(", parent, ").");
  AppendName(kPostgresDialect, out, name);
}

bool AppendOrder(std::string& out, const SqlOrder& order) {
  const bool text = order.type.id() == duckdb::LogicalTypeId::VARCHAR;
  if (text && order.remote_type != "text" && order.remote_type != "name" &&
      !order.remote_type.starts_with("character")) {
    return false;
  }
  absl::StrAppend(&out, order.column, text ? " COLLATE \"C\"" : "",
                  order.descending ? " DESC" : " ASC",
                  order.nulls_first ? " NULLS FIRST" : " NULLS LAST");
  return true;
}

std::string TypeName(const duckdb::LogicalType& type, bool nullable) {
  auto name = PostgresTypeName(ToPostgres(type));
  name += nullable ? "" : " NOT NULL";
  return name;
}

}  // namespace

constinit const SqlDialect kPostgresDialect{
  .no_column = "NULL::boolean",
  .text_collation = "C",
  .compares_nulls = true,
  .describes_commands = true,
  .append_constant = AppendConstant,
  .append_field = AppendField,
  .append_order = AppendOrder,
  .pushes_filters =
    duckdb::Settings::Get<duckdb::PgExperimentalFilterPushdownSetting,
                          duckdb::ClientContext>,
  .pushes_order = duckdb::Settings::Get<duckdb::PgOrderPushdownSetting,
                                        duckdb::ClientContext>,
  .stored_type = ToPostgres,
  .type_name = TypeName,
};

constinit const SqlDialect kPostgresRowIds{
  .compares_nulls = true,
  .append_constant = AppendRowId,
};

}  // namespace sdb::remote
