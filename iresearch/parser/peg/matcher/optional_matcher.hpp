#pragma once

#include <absl/strings/str_cat.h>

#include "iresearch/parser/peg/matcher.hpp"
#include <string>

namespace duckdb {

class OptionalMatcher : public Matcher {
public:
	static constexpr MatcherType TYPE = MatcherType::OPTIONAL;

public:
	explicit OptionalMatcher(Matcher &matcher_p) : Matcher(TYPE), matcher(matcher_p) {
	}

	DUCKDB_API arena_ptr<MatchProcess> StartMatch(MatchState &state) const override;

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		matcher.AddSuggestion(state);
		return SuggestionType::OPTIONAL;
	}

	std::string ToString() const override {
		return absl::StrCat(matcher.GetName(), "?");
	}
	Matcher &GetChildMatcher() {
		return matcher;
	}
	const Matcher &GetChildMatcher() const {
		return matcher;
	}
	MatcherResult EmptyResult(MatchState &state) const {
		if (!state.BuildParseResult()) {
			return MatcherResult::Success();
		}
		if (GetRule()) {
			return state.AllocateParseResult<OptionalParseResult>();
		}
		return MatcherResult::Success(empty_result);
	}

private:
	Matcher &matcher;
	mutable OptionalParseResult empty_result;
};

} // namespace duckdb
