#include "iresearch/parser/token_iterator.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/exception.hpp"

namespace duckdb {

TokenIterator::TokenIterator(MatcherToken *tokens_p, idx_t token_count_p)
    : tokens(tokens_p), token_count(token_count_p) {
}

TokenIterator::TokenIterator(std::vector<MatcherToken> &tokens_p) : TokenIterator(tokens_p.data(), tokens_p.size()) {
	// A new root can receive tokens edited since an earlier match.
	for (auto &token : tokens_p) {
		token.ResetLiteralInfo();
	}
}

TokenIterator TokenIterator::FromTokenizer(std::vector<MatcherToken> &tokens_p) {
	return TokenIterator(tokens_p.data(), tokens_p.size());
}

bool TokenIterator::AtEnd() const {
	auto current = Current();
	return !current || current->type == TokenType::END_OF_INPUT;
}

bool TokenIterator::HasMoreStatements() const {
	for (idx_t index = position; index < token_count; index++) {
		auto type = tokens[index].type;
		if (type == TokenType::END_OF_INPUT) {
			return false;
		}
		if (type != TokenType::TERMINATOR) {
			return true;
		}
	}
	return false;
}

idx_t TokenIterator::EndOffset() const {
	if (token_count == 0) {
		return 0;
	}
	auto &last_token = tokens[token_count - 1];
	return last_token.offset + last_token.text.size();
}

void TokenIterator::ThrowIndexOutOfRange(idx_t index) const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Token index ", index, " is out of range (size ", token_count, ")"));
}

void TokenIterator::ThrowAdvanceOutOfRange(idx_t count) const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Cannot advance TokenIterator by ", count, " tokens from position ", position, " (size ",
	                        token_count, ")"));
}

void TokenIterator::ThrowPositionOutOfRange(idx_t position_p) const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Token position ", position_p, " is out of range (size ", token_count, ")"));
}

void TokenIterator::ThrowForeignIterator() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Cannot set TokenIterator position from a different token collection"));
}

void TokenIterator::SetPreviousTokenType(TokenType type) {
	if (position == 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("TokenIterator has no previous token to annotate"));
	}
	tokens[position - 1].type = type;
}

std::string TokenIterator::ToString() const {
	std::string result;
	for (idx_t index = 0; index < token_count; index++) {
		absl::StrAppend(&result, tokens[index].text, " ");
	}
	return result;
}

} // namespace duckdb
