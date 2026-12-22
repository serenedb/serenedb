#pragma once
#include "iresearch/parser/peg/tokenizer/tokenizer.hpp"

namespace duckdb {

class ParserTokenizerBehavior : public TokenizerBehavior {
public:
	ParserTokenizerBehavior(std::string_view sql, std::vector<MatcherToken> &tokens);
	~ParserTokenizerBehavior() override = default;

	void PushToken(idx_t start, idx_t end, TokenType type, bool unterminated = false) override;
	void OnStatementEnd(idx_t pos) override;
	void OnLastToken(const Tokenizer &tokenizer, TokenizeState state, std::string_view last_word,
	                 idx_t last_pos) override;
	void OnInvalidPrefixedInteger(idx_t start, idx_t end) override;

	static bool IsEmptyQuotedIdentifier(std::string_view sql, idx_t start, idx_t end, TokenType type);
};

} // namespace duckdb
