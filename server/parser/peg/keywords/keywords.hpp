////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/parser/peg/keywords/grammar_literal_table.hpp"
#include "server/parser/peg/literal_info.hpp"
#include "server/parser/simplified_token.hpp"

namespace duckdb {

enum class SuggestionState : uint8_t;

class PEGKeywordHelper {
 public:
  explicit PEGKeywordHelper(const ParsedGrammar& grammar);

 public:
  LiteralInfo LookupKeyword(std::string_view text) const {
    return literal_table.Lookup(text);
  }
  bool IsKeyword(std::string_view text) const {
    return LookupKeyword(text).IsKeyword();
  }
  bool IsGrammarWord(std::string_view text) const;
  KeywordCategory GetKeywordCategory(std::string_view text) const;
  //! Opaque flags accepted in this identifier position, computed when creating
  //! a matcher.
  keyword_categories_t GetIdentifierMask(SuggestionState type) const;
  std::vector<ParserKeyword> KeywordList() const;
  //! Every helper provides an immutable table containing its literals and
  //! keyword flags.
  const GrammarLiteralTable& GetLiteralTable() const { return literal_table; }

 private:
  GrammarLiteralTable literal_table;
};

}  // namespace duckdb
