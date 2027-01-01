////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/parser/options.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/peg/matcher/matcher.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/simplified_token.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/parser/token_iterator.hpp"

namespace duckdb {

class ClientContext;

enum class QueryCompleteness : uint8_t {
  Complete,
  Incomplete,
  Unterminated,
};

//! The parser is responsible for parsing the query and converting it into a set
//! of parsed statements. The parsed statements can then be converted into a
//! plan and executed.
class Parser {
 public:
  explicit Parser(ClientContext& context);
  //! Explicit standalone configuration, without a client context.
  explicit Parser(ParserOptions options);
  //! Built-in semantics and shared built-in grammar, independent of any
  //! connection.
  static Parser GetBuiltinParser();

  //! The parsed SQL statements from an invocation to ParseQuery.
  std::vector<std::unique_ptr<SQLStatement>> statements;

 public:
  //! Attempts to parse a query into a series of SQL statements. Returns
  //! whether or not the parsing was successful. If the parsing was
  //! successful, the parsed statements will be stored in the statements
  //! variable.
  void ParseQuery(std::string_view query);

  std::unique_ptr<SQLStatement> ParseNextStatement(
    TokenIterator& token_iterator, std::string_view query,
    idx_t& next_statement_offset);

  void SetOptions(const ParserOptions& options_p) { options = options_p; }

  QueryCompleteness CheckCompleteness(std::string_view query);

  static TokenIterator Tokenize(std::string_view query,
                                std::vector<MatcherToken>& tokens);
  //! Tokenize a query, returning the raw tokens together with their locations
  static std::vector<SimplifiedToken> Tokenize(std::string_view query);

  //! Tokenize an error message, returning the raw tokens together with their
  //! locations
  static std::vector<SimplifiedToken> TokenizeError(std::string_view error_msg);

  //! Returns a list of all keywords in the parser
  static std::vector<ParserKeyword> KeywordList();
  //! Parses a list of expressions (i.e. the list found in a SELECT clause)
  std::vector<std::unique_ptr<ParsedExpression>> ParseExpressionList(
    std::string_view select_list);
  //! Parses exactly one expression, throwing irs::InternalError otherwise
  std::unique_ptr<ParsedExpression> ParseSingleExpression(
    std::string_view expression);
  //! Parses a single SELECT statement into its node
  std::unique_ptr<QueryNode> ParseSelectNode(std::string_view query);
  //! Parses a list as found in an ORDER BY expression (i.e. including optional
  //! ASCENDING/DESCENDING modifiers)
  std::vector<OrderByNode> ParseOrderList(std::string_view select_list);
  LogicalType ParseType(std::string_view type);

  static void VerifyUTF8(std::string_view query);

 private:
  static constexpr idx_t SHALLOW_STATEMENT_HEIGHT = 64;

  ParserOptions options;
  ParseResultAllocator parse_results;
};

}  // namespace duckdb
