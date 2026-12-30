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

class StringLiteralMatcher : public AtomicMatcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::STRING_LITERAL;

 public:
  StringLiteralMatcher() : AtomicMatcher(TYPE) {}

  bool CanStartWith(const GrammarSymbol& symbol) const override {
    return symbol.token_class == TokenClass::PLAIN_STRING ||
           symbol.token_class == TokenClass::PREFIXED_STRING;
  }

  ParseResult* MatchAtomic(MatchState& state) const override {
    const auto start = state.position;
    state.Consume(TokenType::STRING_LITERAL);
    while (state.tokens[state.position].continues_string) {
      state.Consume(TokenType::STRING_LITERAL);
    }
    if (!state.allocator) {
      return &EMPTY_PARSE_RESULT;
    }
    const auto pieces = state.tokens.subspan(start, state.position - start);
    const auto string_info = GetSpecialStringInfo(pieces.front().text);
    return state.allocator->Make<StringLiteralParseResult>(
      LiteralText(*state.allocator, pieces, string_info), string_info.type);
  }

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override { return "STRING_LITERAL"; }

 private:
  static bool IsDollarQuoted(std::string_view text) {
    return text.front() == '$';
  }

  static std::string_view QuotedBody(std::string_view text,
                                     idx_t prefix_length) {
    return text.substr(prefix_length, text.size() - (prefix_length + 1));
  }

  static std::string Joined(std::span<const MatcherToken> pieces) {
    std::string token{pieces.front().text};
    for (auto& piece : pieces.subspan(1)) {
      token.pop_back();
      token += piece.text.substr(1);
    }
    return token;
  }

  static std::string_view LiteralText(ParseResultAllocator& allocator,
                                      std::span<const MatcherToken> pieces,
                                      SpecialStringInfo string_info) {
    const auto first = pieces.front().text;
    if (IsDollarQuoted(first)) {
      const auto delimiter_length = first.find('$', 1) + 1;
      return first.substr(delimiter_length,
                          first.size() - 2 * delimiter_length);
    }
    if (string_info.type == SpecialStringCharacter::UNICODE_STRING) {
      return pieces.size() == 1 ? allocator.UnquoteUnicode(first)
                                : allocator.UnquoteUnicode(Joined(pieces));
    }
    const bool escapes =
      string_info.type == SpecialStringCharacter::ESCAPE_STRING;
    if (pieces.size() == 1 && !escapes) {
      return allocator.Unquote(QuotedBody(first, string_info.prefix_len), '\'');
    }
    idx_t capacity = 0;
    for (auto& piece : pieces) {
      capacity += piece.text.size();
    }
    auto data = allocator.AllocateText(capacity);
    idx_t size = 0;
    for (auto& piece : pieces) {
      const auto body = QuotedBody(piece.text, string_info.prefix_len);
      size += escapes
                ? ParseResultAllocator::CopyUnescaped(body, data + size)
                : ParseResultAllocator::CopyUnquoted(body, '\'', data + size);
      string_info.prefix_len = 1;
    }
    const auto text = allocator.FinishText(data, size);
    if (escapes) {
      ParseResultAllocator::VerifyUnescaped(text);
    }
    return text;
  }
};

}  // namespace duckdb
