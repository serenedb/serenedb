#pragma once

#include "iresearch/parser/peg/tokenizer/tokenizer.hpp"
#include "iresearch/parser/peg/keyword_helper.hpp"
#include "iresearch/parser/peg/matcher.hpp"

namespace duckdb {

class IdentifierMatcher : public AtomicMatcher {
public:
	static constexpr MatcherType TYPE = MatcherType::VARIABLE;

public:
	IdentifierMatcher(SuggestionState suggestion_type, const PEGKeywordHelper &keyword_helper_p)
	    : AtomicMatcher(TYPE), suggestion_type(suggestion_type),
	      identifier_mask(keyword_helper_p.GetIdentifierMask(suggestion_type)),
	      literal_table(keyword_helper_p.GetLiteralTable()) {
	}

	bool IsQuoted(std::string_view text) const {
		if (text.front() == '"' && text.back() == '"') {
			return true;
		}
		return false;
	}

	bool IsSingleQuoted(std::string_view text) const {
		if (text.front() == '\'' && text.back() == '\'') {
			return true;
		}
		return false;
	}

	static std::string_view Body(std::string_view text) {
		return text.substr(1, text.size() - 2);
	}

	bool IsIdentifier(std::string_view text) const {
		if (text.empty()) {
			return false;
		}
		if (IsSingleQuoted(text) && SupportsStringLiteral()) {
			return true;
		}
		if (IsQuoted(text)) {
			return true;
		}
		if (text.back() == '\'' || Tokenizer::CharacterIsInitialNumber(text[0])) {
			return false;
		}
		return Tokenizer::CharacterIsKeyword(text[0]);
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		auto token = state.token_iterator.Current();
		if (!token) {
			return MatcherResult::Failure();
		}
		const auto &token_text = token->text;
		auto start_offset = optional_idx(token->offset);
		auto token_length = optional_idx(token->text.size());
		if (!MatchIdentifier(state)) {
			return MatcherResult::Failure();
		}
		state.AnnotatePreviousToken(GetTokenType());
		if (!state.BuildParseResult()) {
			return MatcherResult::Success();
		}

		std::string_view result_text;
		if (IsQuoted(token_text)) {
			result_text = state.context.allocator.Unquote(Body(token_text), '"');
		} else if (IsSingleQuoted(token_text) && SupportsStringLiteral()) {
			// a single-quoted token in a table or file-name position is a path, so it is unwrapped but never folded
			result_text = state.context.allocator.Unquote(Body(token_text), '\'');
		} else {
			result_text = state.FoldIdentifier(token_text);
		}
		return state.AllocateParseResult<IdentifierParseResult>(result_text, start_offset, token_length);
	}

	TokenType GetTokenType() const {
		switch (suggestion_type) {
		case SuggestionState::SUGGEST_CATALOG_NAME:
			return TokenType::CATALOG_NAME;
		case SuggestionState::SUGGEST_SCHEMA_NAME:
			return TokenType::SCHEMA_NAME;
		case SuggestionState::SUGGEST_TABLE_NAME:
			return TokenType::TABLE_NAME;
		case SuggestionState::SUGGEST_TYPE_NAME:
			return TokenType::TYPE_NAME;
		case SuggestionState::SUGGEST_COLUMN_NAME:
			return TokenType::COLUMN_NAME;
		case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
			return TokenType::SCALAR_FUNCTION;
		case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
			return TokenType::TABLE_FUNCTION;
		case SuggestionState::SUGGEST_PRAGMA_NAME:
			return TokenType::PRAGMA_FUNCTION;
		case SuggestionState::SUGGEST_SETTING_NAME:
			return TokenType::SETTING_NAME;
		default:
			return TokenType::IDENTIFIER;
		}
	}

	uint8_t FirstTokenClasses() const override {
		return MatcherTokenClass::WORD | (SupportsStringLiteral() ? MatcherTokenClass::SINGLE_QUOTED : 0);
	}

	keyword_categories_t FirstWordCategories() const override {
		return identifier_mask;
	}

	bool SupportsStringLiteral() const {
		switch (suggestion_type) {
		case SuggestionState::SUGGEST_TABLE_NAME:
		case SuggestionState::SUGGEST_FILE_NAME:
			return true;
		default:
			return false;
		}
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		state.AddSuggestion(MatcherSuggestion(suggestion_type));
		return SuggestionType::MANDATORY;
	}

	std::string ToString() const override {
		switch (suggestion_type) {
		case SuggestionState::SUGGEST_KEYWORD:
			return "KEYWORD";
		case SuggestionState::SUGGEST_CATALOG_NAME:
			return "CATALOG_NAME";
		case SuggestionState::SUGGEST_SCHEMA_NAME:
			return "SCHEMA_NAME";
		case SuggestionState::SUGGEST_TABLE_NAME:
			return "TABLE_NAME";
		case SuggestionState::SUGGEST_TYPE_NAME:
			return "TYPE_NAME";
		case SuggestionState::SUGGEST_COLUMN_NAME:
			return "COLUMN_NAME";
		case SuggestionState::SUGGEST_FILE_NAME:
			return "FILE_NAME";
		case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
			return "SCALAR_FUNCTION_NAME";
		case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
			return "TABLE_FUNCTION_NAME";
		case SuggestionState::SUGGEST_PRAGMA_NAME:
			return "PRAGMA_NAME";
		case SuggestionState::SUGGEST_SETTING_NAME:
			return "SETTING_NAME";
		case SuggestionState::SUGGEST_VARIABLE:
			return "VARIABLE";
		default:
			return "?VARIABLE?";
		}
	}

private:
	bool IsAllowedKeyword(TokenIterator &tokens) const {
		auto info = tokens.CurrentLiteralInfo(literal_table);
		return !info.IsKeyword() || info.HasAnyFlags(identifier_mask);
	}

	bool MatchIdentifier(MatchState &state) const {
		auto token = state.token_iterator.Current();
		if (!token) {
			return false;
		}
		auto &token_text = token->text;
		if (!IsAllowedKeyword(state.token_iterator) || !IsIdentifier(token_text)) {
			return false;
		}
		state.token_iterator.Advance();
		state.UpdateMaxTokenIndex();
		return true;
	}

	SuggestionState suggestion_type;
	const keyword_categories_t identifier_mask;
	const GrammarLiteralTable &literal_table;
};

class ReservedIdentifierMatcher : public IdentifierMatcher {
public:
	static constexpr MatcherType TYPE = MatcherType::VARIABLE;

public:
	ReservedIdentifierMatcher(SuggestionState suggestion_type, const PEGKeywordHelper &keyword_helper)
	    : IdentifierMatcher(suggestion_type, keyword_helper) {
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		auto token = state.token_iterator.Current();
		if (!token) {
			return MatcherResult::Failure();
		}
		auto &token_text = token->text;
		auto start_offset = optional_idx(token->offset);
		auto token_length = optional_idx(token->text.size());
		if (!MatchReservedIdentifier(state)) {
			return MatcherResult::Failure();
		}
		state.AnnotatePreviousToken(GetTokenType());
		if (!state.BuildParseResult()) {
			return MatcherResult::Success();
		}
		std::string_view result_text = token_text;
		// unlike IdentifierMatcher this rule does not unwrap path literals, it only has to avoid folding them
		const bool is_path_literal = IsSingleQuoted(token_text) && SupportsStringLiteral();
		if (IsQuoted(token_text)) {
			result_text = state.context.allocator.Unquote(Body(token_text), '"');
		} else if (!is_path_literal) {
			result_text = state.FoldIdentifier(token_text);
		}
		return state.AllocateParseResult<IdentifierParseResult>(result_text, start_offset, token_length);
	}

	keyword_categories_t FirstWordCategories() const override {
		return ~keyword_categories_t();
	}

private:
	bool MatchReservedIdentifier(MatchState &state) const {
		auto token = state.token_iterator.Current();
		if (!token) {
			return false;
		}
		auto &token_text = token->text;
		if (!IsIdentifier(token_text)) {
			return false;
		}
		state.token_iterator.Advance();
		state.UpdateMaxTokenIndex();
		return true;
	}
};

} // namespace duckdb
