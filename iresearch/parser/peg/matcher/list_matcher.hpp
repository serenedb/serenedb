#pragma once

#include <absl/strings/str_cat.h>

#include "iresearch/parser/peg/matcher.hpp"

namespace duckdb {

class ListMatcher : public Matcher {
public:
	static constexpr MatcherType TYPE = MatcherType::LIST;

public:
	ListMatcher() : Matcher(TYPE) {
	}
	explicit ListMatcher(std::vector<std::reference_wrapper<Matcher>> matchers_p) : Matcher(TYPE), matchers(std::move(matchers_p)) {
	}

	DUCKDB_API irs::ArenaUniquePtr<MatchProcess> StartMatch(MatchState &state) const override;

	//! The child that can stand in for this rule's own result, or nullptr when the rule has to build one
	static optional_ptr<ParseResult> FindCollapsibleResult(std::span<const std::reference_wrapper<ParseResult>> children);

	void DiscardSuggestions(std::vector<MatcherSuggestion> &suggestions, idx_t saved_suggestion_size) const {
		if (suppress_suggestions) {
			EraseSuggestions(suggestions, saved_suggestion_size);
		}
	}
	DUCKDB_API static void EraseSuggestions(std::vector<MatcherSuggestion> &suggestions, idx_t saved_suggestion_size);

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		if (suppress_suggestions) {
			return SuggestionType::OPTIONAL;
		}
		for (auto &matcher : matchers) {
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
		for (auto &matcher : matchers) {
			absl::StrAppend(&result, result.size() > 1 ? " " : "", matcher.get().GetName());
		}
		result += ")";
		return result;
	}

public:
	//! If true, this matcher will not contribute autocomplete suggestions (used for rules like ExpressionStatement)
	bool suppress_suggestions = false;
	std::vector<std::reference_wrapper<Matcher>> matchers;
	optional_idx chain_core;
	optional_ptr<const ChainEdges> chain_edges;
	optional_ptr<const ListMatcher> nested_chain_level;
};

} // namespace duckdb
