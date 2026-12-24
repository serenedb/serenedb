//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/token_iterator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_ptr.hpp"
#include <memory>
#include <vector>
#include "iresearch/parser/peg/matcher_token.hpp"

namespace duckdb {

class TokenIterator {
public:
	DUCKDB_API explicit TokenIterator(std::vector<MatcherToken> &tokens);
	DUCKDB_API static TokenIterator FromTokenizer(std::vector<MatcherToken> &tokens);
	TokenIterator(const TokenIterator &other) = default;
	TokenIterator &operator=(const TokenIterator &) = delete;

	DUCKDB_API bool AtEnd() const;
	DUCKDB_API bool HasMoreStatements() const;
	idx_t Position() const {
		return position;
	}
	idx_t Size() const {
		return token_count;
	}
	idx_t ConsumedEndOffset() const {
		auto &last_token = tokens[position - 1];
		return last_token.offset + last_token.text.size();
	}

	optional_ptr<const MatcherToken> Current() const {
		if (position >= token_count) {
			return nullptr;
		}
		return tokens[position];
	}
	LiteralInfo CurrentLiteralInfo(const GrammarLiteralTable &table) {
		return LiteralInfoAt(position, table);
	}
	LiteralInfo LiteralInfoAt(idx_t index, const GrammarLiteralTable &table) {
		if (index >= token_count) {
			return LiteralInfo();
		}
		return tokens[index].GetLiteralInfo(table);
	}
	const MatcherToken &GetToken(idx_t index) const {
		if (index >= token_count) {
			ThrowIndexOutOfRange(index);
		}
		return tokens[index];
	}

	void Advance(idx_t count = 1) {
		if (count > token_count - position) {
			ThrowAdvanceOutOfRange(count);
		}
		position += count;
	}
	void SetPosition(idx_t position_p) {
		if (position_p > token_count) {
			ThrowPositionOutOfRange(position_p);
		}
		position = position_p;
	}
	void SetPosition(const TokenIterator &other) {
		if (tokens != other.tokens) {
			ThrowForeignIterator();
		}
		position = other.position;
	}
	DUCKDB_API void SetPreviousTokenType(TokenType type);

	DUCKDB_API std::string ToString() const;

private:
	TokenIterator(MatcherToken *tokens, idx_t token_count);

	[[noreturn]] DUCKDB_API void ThrowIndexOutOfRange(idx_t index) const;
	[[noreturn]] DUCKDB_API void ThrowAdvanceOutOfRange(idx_t count) const;
	[[noreturn]] DUCKDB_API void ThrowPositionOutOfRange(idx_t position_p) const;
	[[noreturn]] DUCKDB_API void ThrowForeignIterator() const;

private:
	MatcherToken *tokens;
	idx_t token_count;
	idx_t position = 0;
};

} // namespace duckdb
