#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"

#include "iresearch/common/limits.hpp"
#include "iresearch/parser/expression_depth_check.hpp"
#include "iresearch/parser/group_by_node.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/token_iterator.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"
#include "iresearch/parser/statement/prepare_statement.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/function/table_macro_function.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "iresearch/parser/peg/tokenizer/highlight_tokenizer.hpp"
#include "utf8proc_wrapper.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

Parser::Parser(const ParserOptions &options_p) : options(options_p) {
}

Parser::~Parser() = default;
Parser::Parser(Parser &&other) noexcept : statements(std::move(other.statements)), options(other.options) {
}

ParserOptions ParserOptions::Builtin() {
	return ParserOptions();
}

Parser Parser::GetBuiltinParser() {
	return Parser(ParserOptions::Builtin());
}

const CompiledGrammar &Parser::GetGrammar() const {
	return options.grammar ? *options.grammar : CompiledGrammar::Base();
}

static std::string_view ReplaceUnicodeSpaces(std::string_view query, vector<char> &new_query,
                                             vector<UnicodeSpace> &unicode_spaces) {
	if (unicode_spaces.empty()) {
		// no unicode spaces found
		return query;
	}
	idx_t prev = 0;
	for (auto &usp : unicode_spaces) {
		new_query.append_range(query.substr(prev, usp.pos - prev));
		new_query.push_back(' ');
		prev = usp.pos + usp.bytes;
	}
	new_query.append_range(query.substr(prev, query.size() - prev));
	return std::string_view(new_query.data(), new_query.size());
}

static bool IsValidDollarQuotedStringTagFirstChar(const unsigned char &c) {
	// the first character can be between A-Z, a-z, underscore, or \200 - \377
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' || c >= 0x80;
}

static bool IsValidDollarQuotedStringTagSubsequentChar(const unsigned char &c) {
	// subsequent characters can also be between 0-9
	return IsValidDollarQuotedStringTagFirstChar(c) || (c >= '0' && c <= '9');
}

//! Throw a ParserException if `query` contains invalid UTF-8, so the tokenizer never reads past
//! bad bytes (a bad-byte query can otherwise recurse the tokenizer — see ossfuzz clusterfuzz-test-24).
static UnicodeType ValidateUTF8Query(std::string_view query) {
	UnicodeInvalidReason reason = UnicodeInvalidReason::INVALID_UNICODE;
	size_t invalid_pos = 0;
	auto unicode_type = Utf8Proc::Analyze(query.data(), query.size(), &reason, &invalid_pos);
	if (unicode_type != UnicodeType::INVALID) {
		return unicode_type;
	}
	const char *reason_str =
	    reason == UnicodeInvalidReason::BYTE_MISMATCH ? "byte sequence mismatch" : "invalid unicode";
	throw ParserException::SyntaxError(query, StringUtil::Format("Invalid UTF-8 in query (%s)", reason_str),
	                                   optional_idx(NumericCast<idx_t>(invalid_pos)));
}

// This function strips unicode space characters from the query and replaces them with regular spaces
// See here for a list of unicode space characters - https://jkorpela.fi/chars/spaces.html
std::string_view Parser::StripUnicodeSpaces(std::string_view query_str, vector<char> &new_query) {
	const idx_t NBSP_LEN = 2;
	const idx_t USP_LEN = 3;
	idx_t pos = 0;
	unsigned char quote;
	string_t dollar_quote_tag;
	vector<UnicodeSpace> unicode_spaces;
	auto query = const_uchar_ptr_cast(query_str.data());
	auto qsize = query_str.size();

regular:
	for (; pos + 2 < qsize; pos++) {
		if (query[pos] == 0xC2) {
			if (query[pos + 1] == 0xA0) {
				// U+00A0 - C2A0
				unicode_spaces.emplace_back(pos, NBSP_LEN);
			}
		}
		if (query[pos] == 0xE2) {
			if (query[pos + 1] == 0x80) {
				if (query[pos + 2] >= 0x80 && query[pos + 2] <= 0x8B) {
					// U+2000 to U+200B
					// E28080 - E2808B
					unicode_spaces.emplace_back(pos, USP_LEN);
				} else if (query[pos + 2] == 0xAF) {
					// U+202F - E280AF
					unicode_spaces.emplace_back(pos, USP_LEN);
				}
			} else if (query[pos + 1] == 0x81) {
				if (query[pos + 2] == 0x9F) {
					// U+205F - E2819f
					unicode_spaces.emplace_back(pos, USP_LEN);
				} else if (query[pos + 2] == 0xA0) {
					// U+2060 - E281A0
					unicode_spaces.emplace_back(pos, USP_LEN);
				}
			}
		} else if (query[pos] == 0xE3) {
			if (query[pos + 1] == 0x80 && query[pos + 2] == 0x80) {
				// U+3000 - E38080
				unicode_spaces.emplace_back(pos, USP_LEN);
			}
		} else if (query[pos] == 0xEF) {
			if (query[pos + 1] == 0xBB && query[pos + 2] == 0xBF) {
				// U+FEFF - EFBBBF
				unicode_spaces.emplace_back(pos, USP_LEN);
			}
		} else if (query[pos] == '"' || query[pos] == '\'') {
			quote = query[pos];
			pos++;
			goto in_quotes;
		} else if (query[pos] == '$' &&
		           (query[pos + 1] == '$' || IsValidDollarQuotedStringTagFirstChar(query[pos + 1]))) {
			// (optionally tagged) dollar-quoted string
			auto start = &query[++pos];
			for (; pos + 2 < qsize; pos++) {
				if (query[pos] == '$') {
					// end of tag
					dollar_quote_tag =
					    string_t(const_char_ptr_cast(start), NumericCast<uint32_t, int64_t>(&query[pos] - start));
					goto in_dollar_quotes;
				}

				if (!IsValidDollarQuotedStringTagSubsequentChar(query[pos])) {
					// invalid char in dollar-quoted string, continue as normal
					goto regular;
				}
			}
			goto end;
		} else if (query[pos] == '-' && query[pos + 1] == '-') {
			goto in_comment;
		}
	}
	goto end;
in_quotes:
	for (; pos + 1 < qsize; pos++) {
		if (query[pos] == quote) {
			if (query[pos + 1] == quote) {
				// escaped quote
				pos++;
				continue;
			}
			pos++;
			goto regular;
		}
	}
	goto end;
in_dollar_quotes:
	for (; pos + 2 < qsize; pos++) {
		if (query[pos] == '$' &&
		    qsize - (pos + 1) >= dollar_quote_tag.GetSize() + 1 && // found '$' and enough space left
		    query[pos + dollar_quote_tag.GetSize() + 1] == '$' &&  // ending '$' at the right spot
		    memcmp(&query[pos + 1], dollar_quote_tag.GetData(), dollar_quote_tag.GetSize()) == 0) { // tags match
			pos += dollar_quote_tag.GetSize() + 1;
			goto regular;
		}
	}
	goto end;
in_comment:
	for (; pos < qsize; pos++) {
		if (query[pos] == '\n' || query[pos] == '\r') {
			goto regular;
		}
	}
	goto end;
end:
	return ReplaceUnicodeSpaces(query_str, new_query, unicode_spaces);
}

// vector<string> SplitQueries(const string &input_query) {
// 	vector<string> queries;
// 	auto tokenized_input = Parser::Tokenize(input_query);
// 	size_t last_split = 0;
//
// 	for (const auto &token : tokenized_input) {
// 		if (token.type == SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR && input_query[token.start] == ';') {
// 			string segment = input_query.substr(last_split, token.start - last_split);
// 			StringUtil::Trim(segment);
// 			if (!segment.empty()) {
// 				segment.append(";");
// 				queries.push_back(std::move(segment));
// 			}
// 			last_split = token.start + 1;
// 		}
// 	}
// 	string final_segment = input_query.substr(last_split);
// 	StringUtil::Trim(final_segment);
// 	if (!final_segment.empty()) {
// 		queries.push_back(std::move(final_segment));
// 	}
// 	return queries;
// }

std::string_view Parser::NormalizeSQLString(std::string_view query, vector<char> &stripped) {
	// Validate before strip: StripUnicodeSpaces walks multi-byte sequences and assumes valid UTF-8.
	if (ValidateUTF8Query(query) == UnicodeType::ASCII) {
		return query;
	}
	return StripUnicodeSpaces(query, stripped);
}

void Parser::ParseQuery(std::string_view query_p) {
	vector<char> stripped;
	const auto query = NormalizeSQLString(query_p, stripped);
	vector<MatcherToken> tokens;
	ParserTokenizerBehavior behavior(query, tokens);
	auto &tokenizer = GetGrammar().GetTokenizer();
	tokenizer.TokenizeInput(behavior);
	auto token_iterator = TokenIterator::FromTokenizer(tokens);
	while (token_iterator.Current()) {
		auto stmt = ParseTopLevelStatement(token_iterator);
		if (stmt) {
			statements.push_back(std::move(stmt));
		}
	}

	if (!statements.empty()) {
		for (idx_t i = 0; i + 1 < statements.size(); i++) {
			auto start = statements[i]->stmt_location.offset;
			statements[i]->stmt_location = QueryLocation(start, statements[i + 1]->stmt_location.offset - start);
		}
		statements.back()->stmt_location = QueryLocation(statements.back()->stmt_location.offset,
		                                                 query.size() - statements.back()->stmt_location.offset);
		for (auto &statement : statements) {
			statement->query.assign(query.substr(statement->stmt_location.offset, statement->stmt_location.length));
			statement->stmt_location = QueryLocation(0, statement->query.size());
			if (statement->type == StatementType::CREATE_STATEMENT) {
				auto &create = statement->Cast<CreateStatement>();
				create.info->sql = statement->query;
			}
		}
	}
}

static void VerifyStatementDepth(SQLStatement &statement, ExpressionDepthCheck &check) {
	auto verify = [&](unique_ptr<ParsedExpression> &expr) {
		if (expr) {
			check.Verify(*expr);
		}
	};
	auto verify_node = [&](optional_ptr<QueryNode> node) {
		if (node) {
			ParsedExpressionIterator::EnumerateQueryNodeChildren(*node, verify);
		}
	};
	switch (statement.type) {
	case StatementType::SELECT_STATEMENT:
		verify_node(statement.Cast<SelectStatement>().node.get());
		break;
	case StatementType::INSERT_STATEMENT:
		verify_node(statement.Cast<InsertStatement>().node.get());
		break;
	case StatementType::UPDATE_STATEMENT:
		verify_node(statement.Cast<UpdateStatement>().node.get());
		break;
	case StatementType::DELETE_STATEMENT:
		verify_node(statement.Cast<DeleteStatement>().node.get());
		break;
	case StatementType::MERGE_INTO_STATEMENT:
		verify_node(statement.Cast<MergeIntoStatement>().node.get());
		break;
	case StatementType::EXPLAIN_STATEMENT:
		VerifyStatementDepth(*statement.Cast<ExplainStatement>().stmt, check);
		break;
	case StatementType::PREPARE_STATEMENT:
		VerifyStatementDepth(*statement.Cast<PrepareStatement>().statement, check);
		break;
	case StatementType::COPY_STATEMENT: {
		auto &info = *statement.Cast<CopyStatement>().info;
		verify_node(info.select_statement.get());
		verify(info.file_path_expression);
		for (auto &option : info.parsed_options) {
			verify(option.second);
		}
		break;
	}
	case StatementType::SET_STATEMENT: {
		auto &set = statement.Cast<SetStatement>();
		if (set.set_type == SetType::SET) {
			verify(set.Cast<SetVariableStatement>().value);
		}
		break;
	}
	case StatementType::CALL_STATEMENT:
		verify(statement.Cast<CallStatement>().function);
		break;
	case StatementType::EXECUTE_STATEMENT:
		for (auto &value : statement.Cast<ExecuteStatement>().named_values) {
			verify(value.second);
		}
		break;
	case StatementType::CREATE_STATEMENT: {
		auto &info = *statement.Cast<CreateStatement>().info;
		switch (info.type) {
		case CatalogType::VIEW_ENTRY: {
			auto &view = info.Cast<CreateViewInfo>();
			verify_node(view.query ? view.query->node.get() : nullptr);
			break;
		}
		case CatalogType::INDEX_ENTRY: {
			auto &index = info.Cast<CreateIndexInfo>();
			for (auto &expr : index.expressions) {
				verify(expr);
			}
			for (auto &expr : index.parsed_expressions) {
				verify(expr);
			}
			break;
		}
		case CatalogType::MACRO_ENTRY:
		case CatalogType::TABLE_MACRO_ENTRY: {
			auto &macro_info = info.Cast<CreateMacroInfo>();
			for (auto &macro : macro_info.macros) {
				if (macro->type == MacroType::SCALAR_MACRO) {
					verify(macro->Cast<ScalarMacroFunction>().expression);
				} else if (macro->type == MacroType::TABLE_MACRO) {
					verify_node(macro->Cast<TableMacroFunction>().query_node.get());
				}
			}
			break;
		}
		case CatalogType::TABLE_ENTRY: {
			auto &table = info.Cast<CreateTableInfo>();
			verify_node(table.query ? table.query->node.get() : nullptr);
			break;
		}
		default:
			break;
		}
		break;
	}
	default:
		break;
	}
}

unique_ptr<SQLStatement> Parser::ParseTopLevelStatement(TokenIterator &token_iterator) {
	if (!token_iterator.Current()) {
		return nullptr;
	}
	auto &compiled_grammar = GetGrammar();
	idx_t height = 0;
	auto statement = PEGTransformerFactory::TransformTopLevelStatement(token_iterator, options, compiled_grammar,
	                                                                   parse_results, height);
	if (!statement) {
		return statement;
	}
	if (height > SHALLOW_STATEMENT_HEIGHT) {
		ExpressionDepthCheck check;
		VerifyStatementDepth(*statement, check);
	} else {
#ifdef D_ASSERT_IS_ENABLED
		if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
			ExpressionDepthCheck measure;
			VerifyStatementDepth(*statement, measure);
			D_ASSERT(measure.deepest <= height);
		}
#endif
	}
	return statement;
}

vector<SimplifiedToken> Parser::Tokenize(std::string_view query) {
	auto &keyword_helper = DuckDBKeywordHelper::Instance();
	vector<MatcherToken> tokens;
	HighlightTokenizerBehavior behavior(query, tokens);
	Tokenizer tokenizer(keyword_helper);
	tokenizer.TokenizeInput(behavior);

	vector<SimplifiedToken> result;
	result.reserve(tokens.size());
	for (auto &token : tokens) {
		if (token.type == TokenType::END_OF_INPUT || token.type == TokenType::END_OF_INPUT_AUTOCOMPLETE) {
			continue;
		}
		SimplifiedToken simplified;
		simplified.start = token.offset;
		switch (token.type) {
		case TokenType::KEYWORD:
			simplified.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD;
			break;
		case TokenType::STRING_LITERAL:
			simplified.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT;
			break;
		case TokenType::NUMBER_LITERAL:
			simplified.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_NUMERIC_CONSTANT;
			break;
		case TokenType::OPERATOR:
		case TokenType::TERMINATOR:
			simplified.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR;
			break;
		case TokenType::COMMENT:
			simplified.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT;
			break;
		default:
			simplified.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_IDENTIFIER;
			break;
		}
		result.push_back(simplified);
	}
	return result;
}

vector<SimplifiedToken> Parser::TokenizeError(std::string_view error_msg) {
	idx_t error_start = 0;
	idx_t error_end = error_msg.size();

	vector<SimplifiedToken> tokens;
	// find "XXX Error:" - this marks the start of the error message
	auto error = StringUtil::Find(error_msg, "Error:");
	if (error.IsValid()) {
		SimplifiedToken token;
		token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_EMPHASIS;
		token.start = 0;
		tokens.push_back(token);

		token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR;
		token.start = error.GetIndex() + 6;
		tokens.push_back(token);

		error_start = error.GetIndex() + 6;
	} else {
		SimplifiedToken token;
		token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR;
		token.start = 0;
		tokens.push_back(token);
	}

	// find "LINE (number)" - this marks the end of the message
	auto line_pos = StringUtil::Find(error_msg, "\nLINE ");
	if (line_pos.IsValid()) {
		// tokenize between
		error_end = line_pos.GetIndex();
	}

	// now iterate over the
	bool in_quotes = false;
	char quote_char = '\0';
	for (idx_t i = error_start; i < error_end; i++) {
		if (in_quotes) {
			// in a quote - look for the quote character
			if (error_msg[i] == quote_char) {
				SimplifiedToken token;
				token.start = i;
				token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR;
				tokens.push_back(token);
				in_quotes = false;
			}
			if (StringUtil::CharacterIsNewline(error_msg[i])) {
				// found a newline in a quote, abort the quoted state entirely
				tokens.pop_back();
				in_quotes = false;
			}
		} else if (error_msg[i] == '"' || error_msg[i] == '\'') {
			// not quoted and found a quote - enter the quoted state
			SimplifiedToken token;
			token.start = i;
			token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_SUGGESTION;
			token.start++;
			tokens.push_back(token);
			quote_char = error_msg[i];
			in_quotes = true;
		}
	}
	if (in_quotes) {
		// unterminated quotes at the end of the error - pop back the quoted state
		tokens.pop_back();
	}
	if (line_pos.IsValid()) {
		SimplifiedToken token;
		token.start = line_pos.GetIndex() + 1;
		token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_EMPHASIS;
		tokens.push_back(token);

		// tokenize the LINE part
		idx_t query_start;
		for (query_start = line_pos.GetIndex() + 6; query_start < error_msg.size(); query_start++) {
			if (error_msg[query_start] != ':' && !StringUtil::CharacterIsDigit(error_msg[query_start])) {
				break;
			}
		}
		if (query_start < error_msg.size()) {
			token.start = query_start;
			token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR;
			tokens.push_back(token);

			idx_t query_end;
			for (query_end = query_start; query_end < error_msg.size(); query_end++) {
				if (error_msg[query_end] == '\n') {
					break;
				}
			}
			// after LINE XXX: comes a caret - look for it
			idx_t caret_position = error_msg.size();
			bool place_caret = false;
			idx_t caret_start = query_end + 1;
			if (caret_start < error_msg.size()) {
				for (idx_t i = caret_start; i < error_msg.size(); i++) {
					if (error_msg[i] == '^') {
						// found the caret
						// to get the caret position in the query we need to
						caret_position = i - caret_start - ((query_start - line_pos.GetIndex()) - 1);
						place_caret = true;
						break;
					}
				}
			}

			// tokenize the actual query
			auto query_tokens = Tokenize(error_msg.substr(query_start, query_end - query_start));
			for (auto &query_token : query_tokens) {
				if (place_caret) {
					// find the caret position and highlight the identifier it points to
					if (query_token.start >= caret_position) {
						// we need to place the caret here
						query_token.start = query_start + caret_position;
						query_token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_EMPHASIS;
						tokens.push_back(query_token);

						place_caret = false;
						continue;
					}
				}
				switch (query_token.type) {
				case SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD:
					query_token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_EMPHASIS;
					break;
				default:
					query_token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR;
					break;
				}
				query_token.start += query_start;
				tokens.push_back(query_token);
			}
			if (query_end < error_msg.size()) {
				token.start = query_end;
				token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR;
				tokens.push_back(token);
			}
		}
	}
	return tokens;
}

KeywordCategory Parser::ToKeywordCategory(std::string_view text) {
	return DuckDBKeywordHelper::Instance().GetKeywordCategory(text);
}

KeywordCategory Parser::IsKeyword(std::string_view text) {
	return ToKeywordCategory(text);
}

vector<ParserKeyword> Parser::KeywordList() {
	auto &keyword_helper = DuckDBKeywordHelper::Instance();
	return keyword_helper.KeywordList();
}

unique_ptr<QueryNode> Parser::ParseSelectNode(std::string_view query) {
	Parser parser(options);
	parser.ParseQuery(query);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw InternalException("Expected a single select statement");
	}
	return std::move(parser.statements[0]->Cast<SelectStatement>().node);
}

vector<unique_ptr<ParsedExpression>> Parser::ParseExpressionList(std::string_view select_list) {
	// construct a mock query prefixed with SELECT
	string mock_query = absl::StrCat("SELECT ", select_list);
	// parse the query
	Parser parser(options);
	parser.ParseQuery(mock_query);
	// check the statements
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw ParserException("Expected a single SELECT statement");
	}
	auto &select = parser.statements[0]->Cast<SelectStatement>();
	if (select.node->type != QueryNodeType::SELECT_NODE) {
		throw ParserException("Expected a single SELECT node");
	}
	auto &select_node = select.node->Cast<SelectNode>();
	if (!select_node.modifiers.empty()) {
		throw ParserException("Cannot have any modifiers in the expression list");
	}
	if (select_node.where_clause) {
		throw ParserException("Cannot have a WHERE clause in the expression list");
	}
	if (!select_node.groups.group_expressions.empty()) {
		throw ParserException("Cannot have a GROUP BY clause in the expression list");
	}
	if (select_node.having) {
		throw ParserException("Cannot have a HAVING clause in the expression list");
	}
	if (select_node.qualify) {
		throw ParserException("Cannot have a QUALIFY clause in the expression list");
	}
	if (select_node.sample) {
		throw ParserException("Cannot have a SAMPLE clause in the expression list");
	}
	return std::move(select_node.select_list);
}

unique_ptr<ParsedExpression> Parser::ParseSingleExpression(std::string_view expression) {
	auto expressions = ParseExpressionList(expression);
	if (expressions.size() != 1) {
		throw InternalException("Expected a single expression");
	}
	return std::move(expressions[0]);
}

GroupByNode Parser::ParseGroupByList(std::string_view group_by) {
	// construct a mock SELECT query with our group_by expressions
	string mock_query = absl::StrCat("SELECT 42 GROUP BY ", group_by);
	// parse the query
	Parser parser(options);
	parser.ParseQuery(mock_query);
	// check the result
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw ParserException("Expected a single SELECT statement");
	}
	auto &select = parser.statements[0]->Cast<SelectStatement>();
	D_ASSERT(select.node->type == QueryNodeType::SELECT_NODE);
	auto &select_node = select.node->Cast<SelectNode>();
	return std::move(select_node.groups);
}

vector<OrderByNode> Parser::ParseOrderList(std::string_view select_list) {
	// construct a mock query
	string mock_query = absl::StrCat("SELECT * FROM tbl ORDER BY ", select_list);
	// parse the query
	Parser parser(options);
	parser.ParseQuery(mock_query);
	// check the statements
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw ParserException("Expected a single SELECT statement");
	}
	auto &select = parser.statements[0]->Cast<SelectStatement>();
	D_ASSERT(select.node->type == QueryNodeType::SELECT_NODE);
	auto &select_node = select.node->Cast<SelectNode>();
	if (select_node.modifiers.empty() || select_node.modifiers[0]->type != ResultModifierType::ORDER_MODIFIER ||
	    select_node.modifiers.size() != 1) {
		throw ParserException("Expected a single ORDER clause");
	}
	auto &order = select_node.modifiers[0]->Cast<OrderModifier>();
	return std::move(order.orders);
}

void Parser::ParseUpdateList(std::string_view update_list, vector<Identifier> &update_columns,
                             vector<unique_ptr<ParsedExpression>> &expressions) {
	// construct a mock query
	string mock_query = absl::StrCat("UPDATE tbl SET ", update_list);
	// parse the query
	Parser parser(options);
	parser.ParseQuery(mock_query);
	// check the statements
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::UPDATE_STATEMENT) {
		throw ParserException("Expected a single UPDATE statement");
	}
	auto &update = parser.statements[0]->Cast<UpdateStatement>();
	update_columns = update.node->set_info->columns;
	expressions = std::move(update.node->set_info->expressions);
}

vector<vector<unique_ptr<ParsedExpression>>> Parser::ParseValuesList(std::string_view value_list) {
	// construct a mock query
	string mock_query = absl::StrCat("VALUES ", value_list);
	// parse the query
	Parser parser(options);
	parser.ParseQuery(mock_query);
	// check the statements
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw ParserException("Expected a single SELECT statement");
	}
	auto &select = parser.statements[0]->Cast<SelectStatement>();
	if (select.node->type != QueryNodeType::SELECT_NODE) {
		throw ParserException("Expected a single SELECT node");
	}
	auto &select_node = select.node->Cast<SelectNode>();
	if (!select_node.from_table || select_node.from_table->type != TableReferenceType::EXPRESSION_LIST) {
		throw ParserException("Expected a single VALUES statement");
	}
	auto &values_list = select_node.from_table->Cast<ExpressionListRef>();
	return std::move(values_list.values);
}

ColumnList Parser::ParseColumnList(std::string_view column_list) {
	string mock_query = absl::StrCat("CREATE TABLE tbl (", column_list, ")");
	Parser parser(options);
	parser.ParseQuery(mock_query);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::CREATE_STATEMENT) {
		throw ParserException("Expected a single CREATE statement");
	}
	auto &create = parser.statements[0]->Cast<CreateStatement>();
	if (create.info->type != CatalogType::TABLE_ENTRY) {
		throw InternalException("Expected a single CREATE TABLE statement");
	}
	auto &info = create.info->Cast<CreateTableInfo>();
	return std::move(info.columns);
}

ColumnDefinition Parser::ParseColumnDefinition(std::string_view column_definition) {
	auto column_list = ParseColumnList(column_definition);
	return column_list.GetColumn(LogicalIndex(0)).Copy();
}

} // namespace duckdb
