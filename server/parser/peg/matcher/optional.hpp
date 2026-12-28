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

class OptionalMatcher : public Matcher {
 public:
  static constexpr MatcherType TYPE = MatcherType::OPTIONAL;

 public:
  explicit OptionalMatcher(Matcher& matcher_p)
    : Matcher(TYPE), matcher(matcher_p) {}

  SuggestionType AddSuggestionInternal(MatchState& state) const override {
    matcher.AddSuggestion(state);
    return SuggestionType::OPTIONAL;
  }

  std::string ToString() const override {
    return absl::StrCat(matcher.GetName(), "?");
  }
  const Matcher& GetChildMatcher() const { return matcher; }

 private:
  const Matcher& matcher;
};

}  // namespace duckdb
