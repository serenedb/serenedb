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

class RepeatMatcher : public Matcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::REPEAT;

 public:
  explicit RepeatMatcher(Matcher& element_p)
    : Matcher(TYPE), element(element_p) {}

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    element.AddSuggestion(state);
    return SuggestionType::MANDATORY;
  }

  std::string ToString() const override {
    return absl::StrCat(element.GetName(), "*");
  }
  const Matcher& GetChildMatcher() const { return element; }

 private:
  const Matcher& element;
};

}  // namespace duckdb
