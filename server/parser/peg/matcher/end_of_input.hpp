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

//! Consumes the END_OF_INPUT sentinel; wired into the grammar's EndOfInput
//! rule.
class EndOfInputMatcher : public AtomicMatcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::END_OF_INPUT;

 public:
  EndOfInputMatcher() : AtomicMatcher(TYPE) {}

  bool CanStartWith(const GrammarSymbol& symbol) const override {
    return symbol.id == TokenSymbol::END_OF_INPUT;
  }

  ParseResult* MatchAtomic(MatchState& state) const override {
    state.Consume();
    return state.MakeResult<EndOfInputParseResult>();
  }

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override { return "EndOfInput"; }
};

}  // namespace duckdb
