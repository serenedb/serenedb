#pragma once

#include "iresearch/parser/peg/tokenizer/tokenizer.hpp"
#include "iresearch/parser/peg/keyword_helper.hpp"
#include "iresearch/parser/peg/matcher.hpp"

namespace duckdb {

class NumberLiteralMatcher : public AtomicMatcher {
public:
	static constexpr MatcherType TYPE = MatcherType::NUMBER_LITERAL;

public:
	explicit NumberLiteralMatcher() : AtomicMatcher(TYPE) {
		name = "NumberLiteral";
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		auto token = state.token_iterator.Current();
		if (!token) {
			return MatcherResult::Failure();
		}
		auto &token_text = token->text;
		auto start_offset = optional_idx(token->offset);
		auto token_length = optional_idx(token->text.size());
		if (!MatchNumberLiteral(state)) {
			return MatcherResult::Failure();
		}
		state.AnnotatePreviousToken(TokenType::NUMBER_LITERAL);
		return state.AllocateParseResult<NumberParseResult>(token_text, start_offset, token_length);
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return SuggestionType::MANDATORY;
	}

	std::string ToString() const override {
		return "NUMBER_LITERAL";
	}

	uint8_t FirstTokenClasses() const override {
		return MatcherTokenClass::NUMBER;
	}

private:
	static bool MatchNumberLiteral(MatchState &state) {
		auto token = state.token_iterator.Current();
		if (!token) {
			return false;
		}
		auto &token_text = token->text;
		if (token_text.empty() || !Tokenizer::CharacterIsInitialNumber(token_text[0])) {
			return false;
		}
		// A lone '.' is a dot operator, not a number literal (e.g., '?.method()' should not consume '.')
		if (token_text.size() == 1 && token_text[0] == '.') {
			return false;
		}
		if (token_text.size() >= 2 && token_text[0] == '0' && Tokenizer::CharacterIsIntegerPrefix(token_text[1])) {
			if (Tokenizer::PrefixedIntegerLength(token_text) != token_text.size()) {
				return false;
			}
			state.token_iterator.Advance();
			state.UpdateMaxTokenIndex();
			return true;
		}
		bool scientific_notation = false;
		for (idx_t i = 1; i < token_text.size(); i++) {
			if (Tokenizer::CharacterIsScientific(token_text[i])) {
				if (scientific_notation) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Already found scientific notation"));
				}
				scientific_notation = true;
			}
			if (scientific_notation && (token_text[i] == '+' || token_text[i] == '-')) {
				continue;
			}
			if (!Tokenizer::CharacterIsNumber(token_text[i])) {
				return false;
			}
		}
		state.token_iterator.Advance();
		state.UpdateMaxTokenIndex();
		return true;
	}
};

} // namespace duckdb
