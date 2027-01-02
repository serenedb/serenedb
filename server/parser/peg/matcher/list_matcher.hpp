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

#include "server/parser/peg/matcher/matcher.hpp"

namespace duckdb {

class ListMatcher : public Matcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::LIST;

 public:
  explicit ListMatcher(std::vector<std::reference_wrapper<Matcher>> matchers_p)
    : Matcher(TYPE), matchers(std::move(matchers_p)) {}

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    if (suppress_suggestions) {
      return SuggestionType::OPTIONAL;
    }
    for (auto& matcher : matchers) {
      auto suggestion_result = matcher.get().AddSuggestion(state);
      if (suggestion_result == SuggestionType::MANDATORY) {
        // we must match this suggestion before continuing
        return SuggestionType::MANDATORY;
      }
    }
    // all child suggestions were optional - the entire list is optional
    return SuggestionType::OPTIONAL;
  }

  std::string ToString() const override {
    std::string result = "(";
    for (auto& matcher : matchers) {
      absl::StrAppend(&result, result.size() > 1 ? " " : "",
                      matcher.get().GetName());
    }
    result += ')';
    return result;
  }

 public:
  //! If true, this matcher will not contribute autocomplete suggestions (used
  //! for rules like ExpressionStatement)
  bool suppress_suggestions = false;
  bool comma_list = false;
  std::vector<std::reference_wrapper<Matcher>> matchers;
};

}  // namespace duckdb
