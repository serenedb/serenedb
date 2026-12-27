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

#include "sql_utils.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/strip.h>

#include <cstring>
#include <iresearch/formats/byte_escaper.hpp>
#include <iresearch/parser/keyword_helper.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

namespace sdb::pg {
namespace {

constexpr std::string_view kQuotedKeywords[] = {
#include "pg/catalog/generated/keywords.gen.inc"
};

bool ReservedKeyword(std::string_view ident) {
  return absl::c_binary_search(kQuotedKeywords, ident) ||
         !duckdb::KeywordHelper::NamesColumns(ident);
}

}  // namespace

bool LabelRequiresQuotes(std::string_view label) {
  return label.empty() || absl::ascii_isdigit(label.front()) ||
         !absl::c_all_of(label, [](char c) {
           return absl::ascii_islower(c) || absl::ascii_isdigit(c) || c == '_';
         });
}

bool RequiresQuotes(std::string_view ident) {
  return LabelRequiresQuotes(ident) || ReservedKeyword(ident);
}

void AppendIdentifier(std::string& out, std::string_view ident) {
  if (RequiresQuotes(ident)) {
    duckdb::KeywordHelper::AppendQuotedAndEscaped(&out, ident, '"');
  } else {
    out += ident;
  }
}

std::string QuoteIdentifier(std::string_view ident) {
  std::string out;
  AppendIdentifier(out, ident);
  return out;
}

size_t QuotedLiteralSize(std::string_view value) {
  const auto doubled =
    duckdb::CountSpecials(value, duckdb::MatchAny('\'', '\\'));
  return value.size() + doubled + (doubled && value.contains('\\')) + 2;
}

void WriteQuotedLiteral(std::span<char> out, std::string_view value) {
  auto* cursor = out.data();
  if (out.size() == value.size() + 2) {
    *cursor++ = '\'';
    memcpy(cursor, value.data(), value.size());
    cursor += value.size();
  } else {
    if (value.contains('\\')) {
      *cursor++ = 'E';
    }
    *cursor++ = '\'';
    cursor = duckdb::WriteEscaped(cursor, value, duckdb::MatchAny('\'', '\\'),
                                  [](char* to, char c) {
                                    to[0] = c;
                                    to[1] = c;
                                    return to + 2;
                                  });
  }
  *cursor++ = '\'';
  SDB_ASSERT(cursor == out.data() + out.size());
}

void AppendLiteral(std::string& out, std::string_view value) {
  const auto start = out.size();
  out.resize_and_overwrite(
    start + QuotedLiteralSize(value), [&](char* data, size_t size) {
      WriteQuotedLiteral({data + start, data + size}, value);
      return size;
    });
}

std::string QuoteLiteral(std::string_view value) {
  std::string out;
  AppendLiteral(out, value);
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
