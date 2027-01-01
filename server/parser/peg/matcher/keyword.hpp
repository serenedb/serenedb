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

#include <absl/strings/str_cat.h>

#include <string>

#include "server/parser/peg/matcher/matcher.hpp"

namespace duckdb {

class KeywordMatcher : public Matcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::KEYWORD;

 public:
  KeywordMatcher(std::string keyword_p, const KeywordInfo& info,
                 uint16_t symbol)
    : Matcher(TYPE),
      symbol(symbol),
      keyword(std::move(keyword_p)),
      info(info) {}

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    AutoCompleteCandidate candidate(keyword, SuggestionState::SUGGEST_KEYWORD,
                                    info.score_bonus, CandidateType::KEYWORD);
    candidate.extra_char = info.extra_char;
    state.suggestions->emplace_back(std::move(candidate));
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override {
    return absl::StrCat("'", keyword, "'");
  }

  uint16_t Symbol() const { return symbol; }

 private:
  const uint16_t symbol;
  const std::string keyword;
  const KeywordInfo info;
};

}  // namespace duckdb
