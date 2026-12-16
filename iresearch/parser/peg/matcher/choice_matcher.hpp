#pragma once

#include <absl/strings/str_cat.h>

#include "iresearch/parser/peg/matcher.hpp"
#include <string>

namespace duckdb {

class ChoiceMatcher : public Matcher {
public:
	static constexpr MatcherType TYPE = MatcherType::CHOICE;

public:
	ChoiceMatcher() : Matcher(TYPE) {
	}
	explicit ChoiceMatcher(std::vector<std::reference_wrapper<Matcher>> &&matchers_p) : Matcher(TYPE), matchers(std::move(matchers_p)) {
	}

	DUCKDB_API irs::ArenaUniquePtr<MatchProcess> StartMatch(MatchState &state) const override;

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		for (auto &child_matcher : matchers) {
			child_matcher.get().AddSuggestion(state);
		}
		return SuggestionType::MANDATORY;
	}

	std::string ToString() const override {
		std::string result;
		for (auto &matcher : matchers) {
			absl::StrAppend(&result, result.empty() ? "" : " / ", matcher.get().GetName());
		}
		return result;
	}

public:
	bool dispatch_on_literal = false;
	std::vector<std::reference_wrapper<Matcher>> matchers;
};

} // namespace duckdb
