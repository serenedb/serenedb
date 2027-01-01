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

enum class OperatorMatcherMode : uint8_t {
  GENERIC_PRECEDENCE,
  ALL_OPERATORS,
};

class OperatorMatcher : public AtomicMatcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::OPERATOR;

 public:
  explicit OperatorMatcher(
    OperatorMatcherMode mode_p = OperatorMatcherMode::GENERIC_PRECEDENCE)
    : AtomicMatcher(TYPE), mode(mode_p) {}

  bool CanStartWith(const GrammarSymbol& symbol) const override {
    return symbol.token_class == TokenClass::OPERATOR && Accepts(symbol.text);
  }

  ParseResult* MatchAtomic(MatchState& state) const override {
    const auto text = state.Consume().text;
    D_ASSERT(Accepts(text));
    return state.MakeResult<OperatorParseResult>(text);
  }

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override { return "OPERATOR"; }

 private:
  bool Accepts(std::string_view operator_name) const {
    return mode == OperatorMatcherMode::ALL_OPERATORS ||
           !HasSpecialPrecedence(operator_name);
  }
  static bool HasSpecialPrecedence(std::string_view operator_name);

  OperatorMatcherMode mode;
};

}  // namespace duckdb
