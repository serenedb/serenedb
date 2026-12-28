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

class ChoiceMatcher : public Matcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::CHOICE;

 public:
  explicit ChoiceMatcher(
    std::vector<std::reference_wrapper<Matcher>>&& matchers_p)
    : Matcher(TYPE), matchers(std::move(matchers_p)) {}

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    for (auto& child_matcher : matchers) {
      child_matcher.get().AddSuggestion(state);
    }
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override {
    std::string result;
    for (auto& matcher : matchers) {
      absl::StrAppend(&result, result.empty() ? "" : " / ",
                      matcher.get().GetName());
    }
    return result;
  }

 public:
  std::vector<std::reference_wrapper<Matcher>> matchers;
};

}  // namespace duckdb
