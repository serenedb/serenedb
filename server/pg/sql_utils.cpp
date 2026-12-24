////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "sql_utils.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/strip.h>

#include <iresearch/parser/keyword_helper.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

namespace sdb::pg {
namespace {

constexpr std::string_view kQuotedKeywords[] = {
#include "pg/catalog/generated/keywords.gen.inc"
};

bool ReservedKeyword(std::string_view ident) {
  if (absl::c_binary_search(kQuotedKeywords, ident)) {
    return true;
  }
  const auto category = duckdb::KeywordHelper::KeywordCategoryType(ident);
  return category == duckdb::KeywordCategory::KEYWORD_RESERVED ||
         category == duckdb::KeywordCategory::KEYWORD_TYPE_FUNC;
}

}  // namespace

bool RequiresQuotes(std::string_view ident) {
  return ident.empty() || absl::ascii_isdigit(ident.front()) ||
         !absl::c_all_of(ident,
                         [](char c) {
                           return absl::ascii_islower(c) ||
                                  absl::ascii_isdigit(c) || c == '_';
                         }) ||
         ReservedKeyword(ident);
}

std::string QuoteIdentifier(std::string_view ident) {
  if (!RequiresQuotes(ident)) {
    return std::string{ident};
  }
  return duckdb::KeywordHelper::WriteQuotedAndEscaped(ident, '"');
}

std::string QuoteLiteral(std::string_view value) {
  std::string out;
  out.reserve(value.size() + 3);
  if (value.find('\\') != std::string_view::npos) {
    out += 'E';
  }
  out += '\'';
  for (const auto c : value) {
    if (c == '\'' || c == '\\') {
      out += c;
    }
    out += c;
  }
  out += '\'';
  return out;
}

int32_t ParseInt4(std::string_view text) {
  int32_t value = 0;
  if (absl::SimpleAtoi(text, &value)) {
    return value;
  }
  if (absl::c_all_of(absl::StripPrefix(text, "-"), absl::ascii_isdigit)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("value \"", text, "\" is out of range for type integer"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
    ERR_MSG("invalid input syntax for type integer: \"", text, "\""));
}

}  // namespace sdb::pg
