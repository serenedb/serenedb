//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/peg/passthrough_dialect.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/peg/matcher.hpp"

namespace duckdb {

//! Consumes any single token that is not a statement boundary, without interpreting it. Repeating this matcher
//! covers a statement whose syntax this parser does not know, e.g. SQL destined for a remote engine.
class PassthroughTokenMatcher : public AtomicMatcher {
public:
	static constexpr MatcherType TYPE = MatcherType::CUSTOM;

public:
	PassthroughTokenMatcher() : AtomicMatcher(TYPE) {
	}

	bool CanStartWith(const GrammarSymbol &symbol) const override {
		return symbol.id != TokenSymbol::END_OF_INPUT;
	}

	ParseResult *MatchAtomic(MatchState &state) const override {
		if (state.tokens[state.position].type == TokenType::TERMINATOR) {
			return nullptr;
		}
		// always advances, so a repeat over this matcher terminates
		auto &token = state.Consume();
		return state.MakeResult<TokenParseResult>(token.text);
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		// any token matches - there is nothing to suggest
		return SuggestionType::MANDATORY;
	}

	std::string ToString() const override {
		return "PassthroughToken";
	}
};

//! The grammar used while a client is CONNECT-ed to a database that parses nothing locally:
//!
//!   Statement            <- DisconnectStatement / PassthroughStatement
//!   PassthroughStatement <- PassthroughToken+
//!
//! DISCONNECT stays interpreted so the client can always end the connection; every other statement is handed to
//! the remote verbatim. The tokenizer is unchanged, so statement boundaries are DuckDB's.
void ApplyPassthroughDialect(ParsedGrammar &grammar);

} // namespace duckdb
