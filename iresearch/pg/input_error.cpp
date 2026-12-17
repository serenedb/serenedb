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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <iresearch/formats/copy_fields.hpp>
#include <iresearch/pg/catalog/builtin_types.hpp>
#include <iresearch/pg/deserialize.hpp>
#include <iresearch/pg/hooks.hpp>
#include <iresearch/pg/input_error.hpp>
#include <iresearch/pg/types/bytea.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <source_location>
#include <string>

namespace irs::pg {
namespace {

std::exception_ptr DecimalOverflow(const duckdb::LogicalType& type) {
  const auto width = duckdb::DecimalType::GetWidth(type);
  const auto scale = duckdb::DecimalType::GetScale(type);
  const auto digits = width - scale;
  return std::make_exception_ptr(irs::SqlException{
    SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("numeric field overflow"),
      ERR_DETAIL("A field with precision ", width, ", scale ", scale,
                 " must round to an absolute value less than ",
                 digits != 0 ? absl::StrCat("10^", digits) : "1", ".")),
    std::source_location::current()});
}

std::string_view DateTimeTypeName(duckdb::LogicalTypeId type) {
  switch (type) {
    case duckdb::LogicalTypeId::DATE:
      return "date";
    case duckdb::LogicalTypeId::TIMESTAMP:
    case duckdb::LogicalTypeId::TIMESTAMP_SEC:
    case duckdb::LogicalTypeId::TIMESTAMP_MS:
    case duckdb::LogicalTypeId::TIMESTAMP_NS:
      return "timestamp";
    case duckdb::LogicalTypeId::TIMESTAMP_TZ:
      return "timestamp with time zone";
    case duckdb::LogicalTypeId::TIME:
      return "time";
    case duckdb::LogicalTypeId::TIME_TZ:
      return "time with time zone";
    case duckdb::LogicalTypeId::INTERVAL:
      return "interval";
    default:
      return {};
  }
}

}  // namespace

std::string FormatType(duckdb::ClientContext& context,
                       const duckdb::LogicalType& type) {
  const auto oid = Type2Oid(type);
  if (const auto* builtin = FindBaseType(oid)) {
    if (BuiltinLogicalType(*builtin).id() != type.id()) {
      return absl::AsciiStrToLower(type.ToString());
    }
    if (const auto name = SqlTypeName(static_cast<int32_t>(oid));
        !name.empty()) {
      return std::string{name};
    }
  }
  std::string name;
  const auto format = [&] { name = GetHooks().type_name(context, oid); };
  if (context.transaction.HasActiveTransaction()) {
    format();
  } else {
    context.RunFunctionInTransaction(format);
  }
  return name;
}

std::exception_ptr SqlError(int code, std::string message) {
  return std::make_exception_ptr(irs::SqlException{
    SQL_ERROR_DATA(ERR_CODE(code), ERR_MSG(std::move(message))),
    std::source_location::current()});
}

std::exception_ptr InvalidUtf8Error(std::string_view field) {
  return SqlError(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE,
                  duckdb::CopyInvalidUtf8(field));
}

std::exception_ptr BinaryInputError(const InputFailure& failure,
                                    std::string message) {
  if (failure.error) {
    return std::make_exception_ptr(irs::SqlException{
      SqlErrorData{*failure.error}, std::source_location::current()});
  }
  return SqlError(ERRCODE_INVALID_BINARY_REPRESENTATION, std::move(message));
}

std::exception_ptr InputError(duckdb::ClientContext& context,
                              const duckdb::LogicalType& type,
                              std::string_view value,
                              const InputFailure& failure) {
  if (failure.error) {
    return std::make_exception_ptr(irs::SqlException{
      SqlErrorData{*failure.error}, std::source_location::current()});
  }
  const auto& parsed = failure.parsed;
  if (const auto datetime = DateTimeTypeName(type.id()); !datetime.empty()) {
    if (parsed.failure == duckdb::TextFailure::MONTH) {
      return std::make_exception_ptr(irs::SqlException{
        SQL_ERROR_DATA(
          ERR_CODE(ERRCODE_DATETIME_FIELD_OVERFLOW),
          ERR_MSG("date/time field value out of range: \"", value, "\""),
          ERR_HINT("Perhaps you need a different \"DateStyle\" setting.")),
        std::source_location::current()});
    }
    if (parsed.failure == duckdb::TextFailure::RANGE) {
      return SqlError(
        ERRCODE_DATETIME_FIELD_OVERFLOW,
        absl::StrCat("date/time field value out of range: \"", value, "\""));
    }
    if (parsed.failure == duckdb::TextFailure::DISPLACEMENT) {
      return SqlError(
        ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
        absl::StrCat("time zone displacement out of range: \"", value, "\""));
    }
    return SqlError(ERRCODE_INVALID_DATETIME_FORMAT,
                    absl::StrCat("invalid input syntax for type ", datetime,
                                 ": \"", value, "\""));
  }
  if (type.id() == duckdb::LogicalTypeId::BLOB && !parsed.Ok()) {
    return std::make_exception_ptr(irs::SqlException{
      ByteaInputError(value, parsed), std::source_location::current()});
  }
  const auto decimal = type.id() == duckdb::LogicalTypeId::DECIMAL;
  const auto money = decimal && IsMoney(type);
  if (decimal && !money && parsed.OutOfRange()) {
    return DecimalOverflow(type);
  }
  const auto name = FormatType(context, type);
  if ((money || type.IsIntegral()) && parsed.OutOfRange()) {
    return SqlError(
      ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
      absl::StrCat("value \"", value, "\" is out of range for type ", name));
  }
  return SqlError(
    ERRCODE_INVALID_TEXT_REPRESENTATION,
    absl::StrCat("invalid input syntax for type ", name, ": \"", value, "\""));
}

void ThrowInContext(const std::exception_ptr& error, std::string context) {
  irs::pg::SqlErrorData data;
  try {
    std::rethrow_exception(error);
  } catch (const std::exception& e) {
    data = irs::pg::ToSqlError(e);
  }
  data.context = std::move(context);
  THROW_SQL_ERROR_FROM_DATA(std::move(data));
}

}  // namespace irs::pg
