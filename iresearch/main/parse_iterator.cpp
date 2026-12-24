#include "iresearch/main/parse_iterator.hpp"
#include "iresearch/main/database.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/token_iterator.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

ParseIterator::ParseIterator(ClientContext &context_p, std::string_view sql_p) : context(context_p) {
	sql = Parser::NormalizeSQLString(sql_p, stripped);
}

ParseIterator::~ParseIterator() = default;

ParseIterator::ParseIterator(ParseIterator &&) noexcept = default;

ClientContext &ParseIterator::GetClientContext() {
	return context;
}

bool ParseIterator::Peek() {
	auto &client_context = context;
	// Already buffered from a prior Peek — just report it.
	if (current_statement) {
		return true;
	}
	if (exhausted) {
		return false;
	}
	if (parser) {
		parser->SetOptions(client_context.GetParserOptions());
	} else {
		parser = std::make_unique<Parser>(client_context.GetParserOptions());
	}
	EnsureTokenized();
	current_statement = parser->ParseNextStatement(*token_iterator, sql, next_statement_offset);
	exhausted = token_iterator->AtEnd();
	if (exhausted) {
		parser.reset();
	}
	return static_cast<bool>(current_statement);
}

void ParseIterator::EnsureTokenized() {
	if (!token_iterator) {
		// Tokenize the full input once. Subsequent Peek/HasMore calls walk through the iterator;
		// we never re-tokenize. Tokenization is grammar-free.
		ParserTokenizerBehavior behavior(sql, tokens);
		CompiledGrammar::Get(context).GetTokenizer().TokenizeInput(behavior);
		token_iterator = std::make_unique<TokenIterator>(TokenIterator::FromTokenizer(tokens));
	}
}

bool ParseIterator::HasMore() {
	// A statement is already parsed and buffered by a prior Peek.
	if (current_statement) {
		return true;
	}
	if (exhausted) {
		return false;
	}
	EnsureTokenized();
	TokenIterator lookahead(*token_iterator);
	return lookahead.HasMoreStatements();
}

std::unique_ptr<SQLStatement> ParseIterator::GetStatement() {
	if (!current_statement) {
		return nullptr;
	}
	return std::move(current_statement);
}

} // namespace duckdb
