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

#include "iresearch/types/name/quoting.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/string/csv_quoting.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kTakenWords[] = {
#include "iresearch/types/name/keywords.gen.inc"
};

constexpr std::string_view kPostgresTakenWords[] = {
#include "iresearch/types/name/postgres_keywords.gen.inc"
};

bool ReadsAsNumberAfterDot(std::string_view name) {
  return name.size() > 1 && name[0] == '_' && absl::ascii_isdigit(name[1]);
}

}  // namespace

bool IsPlainWord(std::string_view text) {
  return !text.empty() && !absl::ascii_isdigit(text.front()) &&
         absl::c_all_of(text, [](char c) {
           return absl::ascii_islower(c) || absl::ascii_isdigit(c) || c == '_';
         });
}

bool IsTakenByPostgres(std::string_view word) {
  return absl::c_binary_search(kPostgresTakenWords, word);
}

void AppendQuoted(std::string* out, std::string_view text, char quote,
                  char escape) {
  const auto start = out->size();
  out->resize_and_overwrite(
    start + text.size() + CsvEscapes(text, quote, escape) + 2,
    [&](char* data, size_t size) {
      CsvWriteQuoted(data + start, text, quote, escape);
      return size;
    });
}

std::string Quoted(std::string_view text, char quote) {
  std::string result;
  AppendQuoted(&result, text, quote, quote);
  return result;
}

void SQLIdentifierFormatter::operator()(std::string* out,
                                        std::string_view identifier) const {
  if (!IsPlainWord(identifier) || ReadsAsNumberAfterDot(identifier) ||
      absl::c_binary_search(kTakenWords, identifier) ||
      IsTakenByPostgres(identifier)) {
    AppendQuoted(out, identifier, '"');
  } else {
    out->append(identifier);
  }
}

std::string SQLIdentifier::ToString(std::string_view identifier) {
  std::string result;
  SQLIdentifierFormatter{}(&result, identifier);
  return result;
}

std::string SQLLabel::ToString(std::string_view label) {
  return IsPlainWord(label) ? std::string{label} : Quoted(label, '"');
}

std::string SQLQuotedIdentifier::ToString(std::string_view identifier) {
  return Quoted(identifier, '"');
}

std::string SQLString::ToString(std::string_view literal) {
  return Quoted(literal, '\'');
}

std::string IdentifierPathToSQL(std::span<const Identifier> path) {
  return absl::StrJoin(path, ".", SQLIdentifierFormatter{});
}

void SQLStringFormatter::operator()(std::string* out,
                                    std::string_view literal) const {
  AppendQuoted(out, literal, '\'');
}

}  // namespace duckdb
