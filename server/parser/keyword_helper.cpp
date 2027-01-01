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

#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/peg/matcher/matcher.hpp"

namespace duckdb {

KeywordCategory KeywordHelper::KeywordCategoryType(std::string_view text) {
  return CompiledGrammar::Base().GetKeywordHelper().GetKeywordCategory(text);
}

bool KeywordHelper::NamesColumns(std::string_view word) {
  const auto& keywords = CompiledGrammar::Base().GetKeywordHelper();
  const auto known = keywords.LookupKeyword(word);
  return !known.IsKeyword() || known.HasAnyFlags(keywords.GetIdentifierMask(
                                 SuggestionState::SUGGEST_COLUMN_NAME));
}

}  // namespace duckdb
