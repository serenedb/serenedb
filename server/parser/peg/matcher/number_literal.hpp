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

#include <absl/algorithm/container.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/peg/matcher/matcher.hpp"
#include "server/parser/peg/tokenizer/tokenizer.hpp"

namespace duckdb {

class NumberLiteralMatcher : public AtomicMatcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::NUMBER_LITERAL;

 public:
  NumberLiteralMatcher() : AtomicMatcher(TYPE) {}

  bool CanStartWith(const GrammarSymbol& symbol) const override {
    return symbol.token_class == TokenClass::NUMBER;
  }

  ParseResult* MatchAtomic(MatchState& state) const override {
    const auto text = state.tokens[state.position].text;
    if (!IsNumberLiteral(text)) {
      return nullptr;
    }
    state.Consume(TokenType::NUMBER_LITERAL);
    return state.MakeResult<NumberParseResult>(text);
  }

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override { return "NUMBER_LITERAL"; }

 private:
  static bool IsNumberLiteral(std::string_view text) {
    if (text.size() >= 2 && text[0] == '0' &&
        Tokenizer::CharacterIsIntegerPrefix(text[1])) {
      return Tokenizer::PrefixedIntegerLength(text) == text.size();
    }
    if (absl::c_count_if(text, Tokenizer::CharacterIsScientific) > 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Already found scientific notation"));
    }
    return true;
  }
};

}  // namespace duckdb
