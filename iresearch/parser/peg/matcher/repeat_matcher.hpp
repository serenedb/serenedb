#pragma once

#include <absl/strings/str_cat.h>

#include "iresearch/parser/peg/matcher.hpp"

namespace duckdb {

class RepeatMatcher : public Matcher {
public:
	static constexpr MatcherType TYPE = MatcherType::REPEAT;

public:
	explicit RepeatMatcher(Matcher &element_p) : Matcher(TYPE), element(element_p) {
	}

	DUCKDB_API irs::ArenaUniquePtr<MatchProcess> StartMatch(MatchState &state) const override;

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		element.AddSuggestion(state);
		return SuggestionType::MANDATORY;
	}

	std::string ToString() const override {
		return absl::StrCat(element.GetName(), "*");
	}
	const Matcher &GetChildMatcher() const {
		return element;
	}

private:
	Matcher &element;
};

} // namespace duckdb
