#pragma once

#include "iresearch/parser/peg/matcher.hpp"

namespace duckdb {

class StringLiteralMatcher : public AtomicMatcher {
public:
	static constexpr MatcherType TYPE = MatcherType::STRING_LITERAL;

public:
	StringLiteralMatcher() : AtomicMatcher(TYPE) {
	}

	bool CanStartWith(const GrammarSymbol &symbol) const override {
		return symbol.token_class == TokenClass::PLAIN_STRING || symbol.token_class == TokenClass::PREFIXED_STRING;
	}

	ParseResult *MatchAtomic(MatchState &state) const override {
		const auto start = state.position;
		auto &token = state.Consume(TokenType::STRING_LITERAL);
		if (!IsDollarQuoted(token.text)) {
			while (IsContinuation(state.tokens[state.position])) {
				state.Consume(TokenType::STRING_LITERAL);
			}
		}
		if (!state.allocator) {
			return &EMPTY_PARSE_RESULT;
		}
		const auto string_info = GetSpecialStringInfo(token.text);
		const auto pieces = state.tokens.subspan(start, state.position - start);
		auto text = LiteralText(*state.allocator, pieces, string_info.prefix_len);
		if (string_info.type == SpecialStringCharacter::ESCAPE_STRING) {
			text = state.allocator->Unescape(text);
		}
		return state.allocator->Make<StringLiteralParseResult>(text, string_info.type);
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return SuggestionType::MANDATORY;
	}

	std::string ToString() const override {
		return "STRING_LITERAL";
	}

private:
	static bool IsDollarQuoted(std::string_view text) {
		return text.front() == '$';
	}

	static bool IsContinuation(const MatcherToken &token) {
		return token.token_class == TokenClass::PLAIN_STRING && token.preceded_by_newline &&
		       !token.preceded_by_block_comment;
	}

	static std::string_view QuotedBody(std::string_view text, idx_t prefix_length) {
		return text.substr(prefix_length, text.size() - (prefix_length + 1));
	}

	static std::string_view LiteralText(ParseResultAllocator &allocator, std::span<const MatcherToken> pieces,
	                                    idx_t prefix_length) {
		const auto first = pieces.front().text;
		if (IsDollarQuoted(first)) {
			const auto delimiter_length = first.find('$', 1) + 1;
			return first.substr(delimiter_length, first.size() - 2 * delimiter_length);
		}
		if (pieces.size() == 1) {
			return allocator.Unquote(QuotedBody(first, prefix_length), '\'');
		}
		idx_t capacity = 0;
		for (auto &piece : pieces) {
			capacity += piece.text.size();
		}
		auto data = allocator.AllocateText(capacity);
		idx_t size = 0;
		for (auto &piece : pieces) {
			size += ParseResultAllocator::CopyUnquoted(QuotedBody(piece.text, prefix_length), '\'', data + size);
			prefix_length = 1;
		}
		return allocator.FinishText(data, size);
	}
};

} // namespace duckdb
