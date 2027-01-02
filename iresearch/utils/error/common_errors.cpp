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

#include "iresearch/utils/error/common_errors.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {

void ThrowDivisionByZero() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DIVISION_BY_ZERO),
                  ERR_MSG("division by zero"));
}

void ThrowOverflow() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("value out of range: overflow"));
}

void ThrowUnderflow() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("value out of range: underflow"));
}

void ThrowBigintOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("bigint out of range"));
}

void ThrowNumericOverflow() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("value overflows numeric format"));
}

void ThrowDateOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Date out of range"));
}

void ThrowDatetimeOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Date and time not in timestamp range"));
}

void ThrowTimestampOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("timestamp out of range"));
}

void ThrowIntervalOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("interval out of range"));
}

void ThrowInfiniteTime(std::string_view type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Can't get ", type, " of infinite TIMESTAMP"));
}

void ThrowOutOfMemory(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                  ERR_MSG("Failed to allocate ", what),
                  ERR_HINT(pg::kOutOfMemoryAdvice));
}

void ThrowNoColumn(std::string_view column, std::string_view relation,
                   std::string_view hint) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                  ERR_MSG("column \"", column, "\" of relation \"", relation,
                          "\" does not exist"),
                  ERR_HINT(hint));
}

void ThrowNullArgument(std::string_view name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                  ERR_MSG("Cannot use NULL as argument for ", name));
}

void ThrowRedundantOptions() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("conflicting or redundant options"));
}

void ThrowInvalidSetting(std::string_view name, std::string_view value,
                         std::string_view hint, std::string_view detail) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("invalid value for parameter \"", name, "\": \"", value, "\""),
    ERR_DETAIL(detail), ERR_HINT(hint));
}

}  // namespace irs
