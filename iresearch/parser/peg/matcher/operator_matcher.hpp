#pragma once

#include "iresearch/parser/peg/tokenizer/tokenizer.hpp"
#include "iresearch/parser/peg/keyword_helper.hpp"
#include "iresearch/parser/peg/matcher.hpp"

namespace duckdb {

enum class OperatorMatcherMode : uint8_t { GENERIC_PRECEDENCE, ALL_OPERATORS };

class OperatorMatcher : public AtomicMatcher {
public:
	static constexpr MatcherType TYPE = MatcherType::OPERATOR;

public:
	explicit OperatorMatcher(OperatorMatcherMode mode_p = OperatorMatcherMode::GENERIC_PRECEDENCE)
	    : AtomicMatcher(TYPE), mode(mode_p) {
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		auto token = state.token_iterator.Current();
		if (!token || !(token->token_classes & MatcherTokenClass::OPERATOR) ||
		    (mode == OperatorMatcherMode::GENERIC_PRECEDENCE && HasSpecialPrecedence(token->text))) {
			return MatcherResult::Failure();
		}
		state.token_iterator.Advance();
		state.UpdateMaxTokenIndex();
		return state.AllocateParseResult<OperatorParseResult>(token->text, optional_idx(token->offset),
		                                                      optional_idx(token->text.size()));
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return SuggestionType::MANDATORY;
	}

	std::string ToString() const override {
		return "OPERATOR";
	}

	uint8_t FirstTokenClasses() const override {
		return MatcherTokenClass::OPERATOR;
	}

private:
	static bool HasSpecialPrecedence(std::string_view operator_name);

	OperatorMatcherMode mode;
};

} // namespace duckdb
