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

#include "server/parser/keyword_helper.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_join.h>

#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/peg/matcher/matcher.hpp"
#include "server/parser/sql_utils.hpp"

namespace duckdb {
namespace {

bool ReadsAsNumberAfterDot(std::string_view name) {
  return name.size() > 1 && name[0] == '_' && absl::ascii_isdigit(name[1]);
}

bool IsFreeEverywhere(std::string_view word) {
  const auto category = KeywordHelper::KeywordCategoryType(word);
  return category == KeywordCategory::KEYWORD_NONE ||
         category == KeywordCategory::KEYWORD_UNRESERVED;
}

}  // namespace

KeywordCategory KeywordHelper::KeywordCategoryType(std::string_view text) {
  return CompiledGrammar::Base().GetKeywordHelper().GetKeywordCategory(text);
}

bool KeywordHelper::NamesColumns(std::string_view word) {
  const auto& keywords = CompiledGrammar::Base().GetKeywordHelper();
  const auto known = keywords.LookupKeyword(word);
  return !known.IsKeyword() || known.HasAnyFlags(keywords.GetIdentifierMask(
                                 SuggestionState::SUGGEST_COLUMN_NAME));
}

void KeywordHelper::AppendQuotedAndEscaped(std::string* out,
                                           std::string_view text, char quote) {
  out->reserve(out->size() + text.size() + 2);
  out->push_back(quote);
  for (const char c : text) {
    if (c == quote) {
      out->push_back(quote);
    }
    out->push_back(c);
  }
  out->push_back(quote);
}

std::string KeywordHelper::WriteQuotedAndEscaped(std::string_view text,
                                                 char quote) {
  std::string result;
  AppendQuotedAndEscaped(&result, text, quote);
  return result;
}

void SQLIdentifierFormatter::operator()(std::string* out,
                                        std::string_view identifier) const {
  if (ReadsAsNumberAfterDot(identifier) || !IsFreeEverywhere(identifier) ||
      sdb::pg::RequiresQuotes(identifier)) {
    KeywordHelper::AppendQuotedAndEscaped(out, identifier, '"');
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
  return sdb::pg::LabelRequiresQuotes(label)
           ? KeywordHelper::WriteQuotedAndEscaped(label, '"')
           : std::string{label};
}

std::string SQLQuotedIdentifier::ToString(std::string_view identifier) {
  return KeywordHelper::WriteQuotedAndEscaped(identifier, '"');
}

std::string SQLString::ToString(std::string_view literal) {
  return KeywordHelper::WriteQuotedAndEscaped(literal, '\'');
}

std::string IdentifierPathToSQL(std::span<const Identifier> path) {
  return absl::StrJoin(path, ".", SQLIdentifierFormatter{});
}

void SQLStringFormatter::operator()(std::string* out,
                                    std::string_view literal) const {
  KeywordHelper::AppendQuotedAndEscaped(out, literal, '\'');
}

}  // namespace duckdb
