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
      token_type(GetTokenType(suggestion_type)),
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

  static TokenType GetTokenType(SuggestionState suggestion_type) {
    switch (suggestion_type) {
      case SuggestionState::SUGGEST_CATALOG_NAME:
        return TokenType::CATALOG_NAME;
      case SuggestionState::SUGGEST_SCHEMA_NAME:
        return TokenType::SCHEMA_NAME;
      case SuggestionState::SUGGEST_TABLE_NAME:
        return TokenType::TABLE_NAME;
      case SuggestionState::SUGGEST_TYPE_NAME:
        return TokenType::TYPE_NAME;
      case SuggestionState::SUGGEST_COLUMN_NAME:
        return TokenType::COLUMN_NAME;
      case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
        return TokenType::SCALAR_FUNCTION;
      case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
        return TokenType::TABLE_FUNCTION;
      case SuggestionState::SUGGEST_PRAGMA_NAME:
        return TokenType::PRAGMA_FUNCTION;
      case SuggestionState::SUGGEST_SETTING_NAME:
        return TokenType::SETTING_NAME;
      default:
        return TokenType::IDENTIFIER;
    }
  }

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    state.suggestions->emplace_back(suggestion_type);
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override {
    switch (suggestion_type) {
      case SuggestionState::SUGGEST_KEYWORD:
        return "KEYWORD";
      case SuggestionState::SUGGEST_CATALOG_NAME:
        return "CATALOG_NAME";
      case SuggestionState::SUGGEST_SCHEMA_NAME:
        return "SCHEMA_NAME";
      case SuggestionState::SUGGEST_TABLE_NAME:
        return "TABLE_NAME";
      case SuggestionState::SUGGEST_TYPE_NAME:
        return "TYPE_NAME";
      case SuggestionState::SUGGEST_COLUMN_NAME:
        return "COLUMN_NAME";
      case SuggestionState::SUGGEST_FILE_NAME:
        return "FILE_NAME";
      case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
        return "SCALAR_FUNCTION_NAME";
      case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
        return "TABLE_FUNCTION_NAME";
      case SuggestionState::SUGGEST_PRAGMA_NAME:
        return "PRAGMA_NAME";
      case SuggestionState::SUGGEST_SETTING_NAME:
        return "SETTING_NAME";
      case SuggestionState::SUGGEST_VARIABLE:
        return "VARIABLE";
      default:
        return "?VARIABLE?";
    }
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
