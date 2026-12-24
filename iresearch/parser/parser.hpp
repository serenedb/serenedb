//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parser.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/column_list.hpp"
#include "iresearch/parser/simplified_token.hpp"
#include "iresearch/parser/parser_options.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/common/exception/parser_exception.hpp"

namespace duckdb {

class ClientContext;
struct CompiledGrammar;
struct MatcherToken;
class TokenIterator;
class GroupByNode;
struct UnicodeSpace {
	UnicodeSpace(idx_t pos, idx_t bytes) : pos(pos), bytes(bytes) {
	}

	idx_t pos;
	idx_t bytes;
};

enum class QueryCompleteness : uint8_t { Complete, Incomplete, Unterminated };

//! The parser is responsible for parsing the query and converting it into a set
//! of parsed statements. The parsed statements can then be converted into a
//! plan and executed.
class Parser {
public:
	//! Snapshot the connection's parser settings, extensions and cached grammar.
	explicit Parser(ClientContext &context);
	//! Preserve identifier spelling when reparsing generated SQL.
	explicit Parser(ClientContext &context, IdentifierCaseMode identifier_case_mode);
	//! Explicit standalone configuration, without a client context.
	explicit Parser(const ParserOptions &options);
	Parser(Parser &&other) noexcept;
	//! Built-in semantics and shared built-in grammar, independent of any connection.
	static Parser GetBuiltinParser();
	~Parser();

	//! The parsed SQL statements from an invocation to ParseQuery.
	std::vector<std::unique_ptr<SQLStatement>> statements;

public:
	//! Attempts to parse a query into a series of SQL statements. Returns
	//! whether or not the parsing was successful. If the parsing was
	//! successful, the parsed statements will be stored in the statements
	//! variable.
	void ParseQuery(std::string_view query);

	//! Parse a single TopLevelStatement from an already-tokenized stream. On success advances
	//! `token_iterator` past the consumed tokens and returns
	//! the SQLStatement. Returns nullptr at end-of-input or when the matched TLS was a
	//! separator-only run (no statement). Throws ParserException on syntax error.
	//!
	//! Does NOT populate `stmt->query` — the caller owns the source string and can slice it
	//! using `stmt->stmt_location` if needed.
	DUCKDB_API std::unique_ptr<SQLStatement> ParseTopLevelStatement(TokenIterator &token_iterator);

	void SetOptions(const ParserOptions &options_p) {
		options = options_p;
	}

	QueryCompleteness CheckCompleteness(std::string_view query);

	//! Tokenize a query, returning the raw tokens together with their locations
	static std::vector<SimplifiedToken> Tokenize(std::string_view query);

	//! Tokenize an error message, returning the raw tokens together with their locations
	static std::vector<SimplifiedToken> TokenizeError(std::string_view error_msg);

	//! Returns a list of all keywords in the parser
	static std::vector<ParserKeyword> KeywordList();
	//! Parses a list of expressions (i.e. the list found in a SELECT clause)
	DUCKDB_API std::vector<std::unique_ptr<ParsedExpression>> ParseExpressionList(std::string_view select_list);
	//! Parses exactly one expression, throwing an InternalException otherwise
	DUCKDB_API std::unique_ptr<ParsedExpression> ParseSingleExpression(std::string_view expression);
	//! Parses a single SELECT statement into its node
	DUCKDB_API std::unique_ptr<QueryNode> ParseSelectNode(std::string_view query);
	//! Parses a list as found in an ORDER BY expression (i.e. including optional ASCENDING/DESCENDING modifiers)
	std::vector<OrderByNode> ParseOrderList(std::string_view select_list);
	//! Parses a column list (i.e. as found in a CREATE TABLE statement)
	ColumnList ParseColumnList(std::string_view column_list);

	static std::string_view StripUnicodeSpaces(std::string_view query_str, std::vector<char> &new_query);

	//! Normalize a query string before parsing: validate UTF-8 (throws on invalid), then strip
	//! non-ASCII Unicode spaces
	static std::string_view NormalizeSQLString(std::string_view query, std::vector<char> &stripped);

private:
	static constexpr idx_t SHALLOW_STATEMENT_HEIGHT = 64;

	const CompiledGrammar &GetGrammar() const;

	ParserOptions options;
	ParseResultAllocator parse_results;
};
} // namespace duckdb
