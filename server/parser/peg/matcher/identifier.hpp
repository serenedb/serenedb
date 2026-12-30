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

#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>

#include "server/parser/peg/matcher/matcher.hpp"

namespace duckdb {

class IdentifierMatcher : public AtomicMatcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::VARIABLE;

 public:
  IdentifierMatcher(SuggestionState suggestion_type,
                    keyword_categories_t identifier_mask)
    : AtomicMatcher(TYPE),
      suggestion_type(suggestion_type),
      token_type(InfoOf(suggestion_type).token),
      identifier_mask(identifier_mask) {}

  bool CanStartWith(const GrammarSymbol& symbol) const override {
    return symbol.token_class == TokenClass::WORD &&
           (!symbol.literal.IsKeyword() ||
            symbol.literal.HasAnyFlags(identifier_mask));
  }

  ParseResult* MatchAtomic(MatchState& state) const override {
    auto& token = state.Consume(token_type);
    if (!state.allocator) {
      return &EMPTY_PARSE_RESULT;
    }
    return state.allocator->Make<IdentifierParseResult>(
      IdentifierText(state, token.text));
  }

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    state.suggestions->emplace_back(suggestion_type);
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override {
    return std::string{
      absl::StripPrefix(magic_enum::enum_name(suggestion_type), "SUGGEST_")};
  }

 private:
  static std::string_view IdentifierText(MatchState& state,
                                         std::string_view text) {
    if (text.starts_with('"')) {
      return state.allocator->Unquote(text.substr(1, text.size() - 2), '"');
    }
    return HasUnicodePrefix(text) ? state.allocator->UnquoteUnicode(text)
                                  : state.allocator->Lower(text);
  }

  const SuggestionState suggestion_type;
  const TokenType token_type;
  const keyword_categories_t identifier_mask;
};

}  // namespace duckdb
