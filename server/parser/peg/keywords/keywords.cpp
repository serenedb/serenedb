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

#include "server/parser/peg/keywords/keywords.hpp"

#include <absl/strings/ascii.h>

#include "server/parser/peg/matcher/matcher.hpp"

namespace duckdb {
namespace {

constexpr auto KEYWORD_UNRESERVED = keyword_categories_t::CreateCategory(0);
constexpr auto KEYWORD_RESERVED = keyword_categories_t::CreateCategory(1);
constexpr auto KEYWORD_TYPE_FUNC = keyword_categories_t::CreateCategory(2);
constexpr auto KEYWORD_COL_NAME = keyword_categories_t::CreateCategory(3);
constexpr auto KEYWORD_TYPE_NAME = keyword_categories_t::CreateCategory(4);
constexpr auto KEYWORD_BARE_LABEL = keyword_categories_t::CreateCategory(5);
constexpr auto KEYWORD_TABLE_OPERATOR = keyword_categories_t::CreateCategory(6);
constexpr auto KEYWORD_NAME = KEYWORD_UNRESERVED | KEYWORD_TABLE_OPERATOR;

constexpr KeywordRule KEYWORD_RULES[] = {
  {"UnreservedKeyword", KEYWORD_UNRESERVED},
  {"ReservedKeyword", KEYWORD_RESERVED},
  {"TypeFuncKeyword", KEYWORD_TYPE_FUNC},
  {"ColumnNameKeyword", KEYWORD_COL_NAME},
  {"TypeNameKeyword", KEYWORD_TYPE_NAME},
  {"BareLabelKeyword", KEYWORD_BARE_LABEL},
  {"TableOperatorKeyword", KEYWORD_TABLE_OPERATOR},
};

}  // namespace

PEGKeywordHelper::PEGKeywordHelper(const ParsedGrammar& grammar)
  : literal_table(grammar, KEYWORD_RULES) {}

bool PEGKeywordHelper::IsGrammarWord(std::string_view text) const {
  if (text.empty() || !(absl::ascii_isalpha(text[0]) || text[0] == '_')) {
    return false;
  }
  return LookupKeyword(text).LiteralId() != 0;
}

KeywordCategory PEGKeywordHelper::GetKeywordCategory(
  std::string_view text) const {
  const auto info = LookupKeyword(text);
  if (info.HasAnyFlags(KEYWORD_RESERVED)) {
    return KeywordCategory::KEYWORD_RESERVED;
  }
  if (info.HasAnyFlags(KEYWORD_NAME)) {
    return KeywordCategory::KEYWORD_UNRESERVED;
  }
  if (info.HasAnyFlags(KEYWORD_TYPE_FUNC)) {
    return KeywordCategory::KEYWORD_TYPE_FUNC;
  }
  if (info.HasAnyFlags(KEYWORD_COL_NAME)) {
    return KeywordCategory::KEYWORD_COL_NAME;
  }
  return KeywordCategory::KEYWORD_NONE;
}

keyword_categories_t PEGKeywordHelper::GetIdentifierMask(
  SuggestionState type) const {
  switch (type) {
    case SuggestionState::SUGGEST_BARE_LABEL:
      return KEYWORD_BARE_LABEL;
    case SuggestionState::SUGGEST_BARE_ALIAS:
      return KEYWORD_UNRESERVED | KEYWORD_COL_NAME;
    case SuggestionState::SUGGEST_TYPE_NAME:
      return KEYWORD_NAME | KEYWORD_TYPE_NAME;
    case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
    case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
      return KEYWORD_NAME | KEYWORD_TYPE_FUNC;
    default:
      return KEYWORD_NAME | KEYWORD_COL_NAME;
  }
}

std::vector<ParserKeyword> PEGKeywordHelper::KeywordList() const {
  std::vector<ParserKeyword> result;
  auto add_keywords = [&](keyword_categories_t category, const char* name) {
    for (auto& literal : literal_table.Literals()) {
      if (literal.info.HasAnyFlags(category)) {
        result.emplace_back(absl::AsciiStrToLower(literal.text), name);
      }
    }
  };
  add_keywords(KEYWORD_RESERVED, "reserved");
  add_keywords(KEYWORD_NAME, "unreserved");
  add_keywords(KEYWORD_TYPE_FUNC, "type_function");
  add_keywords(KEYWORD_COL_NAME, "column_name");
  return result;
}

}  // namespace duckdb
