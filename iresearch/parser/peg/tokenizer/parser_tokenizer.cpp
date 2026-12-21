#include "iresearch/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/query_location.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

static bool IsEmptyQuotedIdentifier(std::string_view sql, idx_t start, idx_t end, TokenType type) {
	return type == TokenType::IDENTIFIER && end == start + 2 && sql.substr(start, 2) == "\"\"";
}

ParserTokenizerBehavior::ParserTokenizerBehavior(std::string_view sql, std::vector<MatcherToken> &tokens)
    : TokenizerBehavior(sql, tokens) {
}

void ParserTokenizerBehavior::PushToken(idx_t start, idx_t end, TokenType type, bool unterminated) {
	if (type == TokenType::COMMENT && unterminated) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("unterminated /* comment at or near \"", sql.substr(start, end - start), "\""),
		                CURSOR_POS(QueryLocation(start, 0)));
	}
	if (IsEmptyQuotedIdentifier(sql, start, end, type)) {
		throw ParserException::SyntaxError(sql, "zero-length delimited identifier", optional_idx(start));
	}
	TokenizerBehavior::PushToken(start, end, type, unterminated);
}

void ParserTokenizerBehavior::OnStatementEnd(idx_t pos) {
	// Always emit ';' as a TERMINATOR token so the grammar can consume it.
	// Statement boundaries are determined by the PEG grammar (Program rule), not the tokenizer.
	tokens.emplace_back(";", pos, TokenType::TERMINATOR);
}

void ParserTokenizerBehavior::OnLastToken(const Tokenizer &tokenizer, TokenizeState state, std::string_view last_word,
                                          idx_t last_pos) {
	switch (state) {
	case TokenizeState::STRING_LITERAL:
		throw ParserException::SyntaxError(sql, "unterminated string literal", optional_idx(last_pos));
	case TokenizeState::QUOTED_IDENTIFIER:
		throw ParserException::SyntaxError(sql, "unterminated quoted identifier", optional_idx(last_pos));
	default:
		break;
	}
	TokenizerBehavior::OnLastToken(tokenizer, state, last_word, last_pos);
}

void ParserTokenizerBehavior::OnInvalidPrefixedInteger(idx_t start, idx_t end) {
	const auto text = sql.substr(start, end - start);
	if (text.size() == 2 || (text.size() == 3 && text[2] == '_')) {
		const auto prefix = absl::ascii_tolower(text[1]);
		const auto base = prefix == 'x' ? "hexadecimal" : prefix == 'o' ? "octal" : "binary";
		throw ParserException::SyntaxError(sql, absl::StrCat("invalid ", base, " integer at or near \"", text, "\""),
		                                   optional_idx(start));
	}
	throw ParserException::SyntaxError(
	    sql, absl::StrCat("trailing junk after numeric literal at or near \"", text, "\""), optional_idx(start));
}

} // namespace duckdb
