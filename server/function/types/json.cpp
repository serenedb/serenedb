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

#include "server/function/types/json.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::pg {

void ThrowInvalidJson(std::string_view detail) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("invalid input syntax for type json"),
                  ERR_DETAIL(detail));
}

void ThrowInvalidJson(simdjson::error_code error) {
  ThrowInvalidJson(simdjson::error_message(error));
}

void ThrowNulInJson() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNTRANSLATABLE_CHARACTER),
                  ERR_MSG("unsupported Unicode escape sequence"),
                  ERR_DETAIL("\\u0000 cannot be converted to text."));
}

void ThrowNotJsonObject(bool array) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("cannot call populate_composite on ",
                          array ? "an array" : "a scalar"));
}

void ThrowNotJsonArray(std::string_view key, std::string_view element) {
  if (key.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("expected JSON array"));
  }
  if (element.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("expected JSON array"),
                    ERR_HINT("See the value of key \"", key, "\"."));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
    ERR_MSG("expected JSON array"),
    ERR_HINT("See the array element ", element, " of key \"", key, "\"."));
}

void ValidateJson(duckdb::JSONTreeParser& parser, std::string_view text) {
  duckdb::JSONParseError error;
  if (!parser.IsValid(text.data(), text.size(), error)) [[unlikely]] {
    ThrowInvalidJson(error.message);
  }
}

}  // namespace irs::pg
