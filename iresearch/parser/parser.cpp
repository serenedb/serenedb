#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"

#include "iresearch/common/error_data.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/parser/expression_depth_check.hpp"
#include "iresearch/parser/group_by_node.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/token_iterator.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/visit_query.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"
#include "iresearch/parser/statement/prepare_statement.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "iresearch/parser/peg/tokenizer/highlight_tokenizer.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/utf8_utils.hpp"

#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

namespace {

Allocator &ArenaMemory(ParserOptions &options) {
	return options.context ? BufferAllocator::Get(*options.context) : Allocator::DefaultAllocator();
}

idx_t SkipWhitespace(std::string_view query, idx_t offset) {
	return query.size() - absl::StripLeadingAsciiWhitespace(query.substr(offset)).size();
}

} // namespace

Parser::Parser(ParserOptions options_p) : options(options_p), parse_results(ArenaMemory(options)) {
}

Parser::~Parser() = default;

Parser Parser::GetBuiltinParser() {
	return Parser(ParserOptions {});
}

static std::string_view ReplaceUnicodeSpaces(std::string_view query, std::vector<char> &new_query,
                                             std::vector<UnicodeSpace> &unicode_spaces) {
	if (unicode_spaces.empty()) {
		// no unicode spaces found
		return query;
	}
	idx_t prev = 0;
	for (auto &usp : unicode_spaces) {
		new_query.append_range(query.substr(prev, usp.pos - prev));
		new_query.insert(new_query.end(), usp.bytes, ' ');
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

namespace {

//! Throw a ParserException if `query` contains invalid UTF-8, so the tokenizer never reads past
//! bad bytes (a bad-byte query can otherwise recurse the tokenizer — see ossfuzz clusterfuzz-test-24).
irs::utf8_utils::UnicodeType ValidateUTF8Query(std::string_view query) {
	irs::utf8_utils::UnicodeInvalidReason reason = irs::utf8_utils::UnicodeInvalidReason::InvalidUnicode;
	size_t invalid_pos = 0;
	auto unicode_type = irs::utf8_utils::Analyze(query.data(), query.size(), &reason, &invalid_pos);
	if (unicode_type != irs::utf8_utils::UnicodeType::Invalid) {
		return unicode_type;
	}
	const char *reason_str =
	    reason == irs::utf8_utils::UnicodeInvalidReason::ByteMismatch ? "byte sequence mismatch" : "invalid unicode";
	throw ParserException::SyntaxError(query, absl::StrCat("Invalid UTF-8 in query (", reason_str, ")"),
	                                   optional_idx(NumericCast<idx_t>(invalid_pos)));
}

class CompletenessTokenizerBehavior final : public TokenizerBehavior {
public:
	using TokenizerBehavior::TokenizerBehavior;

	void PushToken(idx_t start, idx_t end, TokenType type, bool token_unterminated) final {
		unterminated |= token_unterminated;
		invalid |= ParserTokenizerBehavior::IsEmptyQuotedIdentifier(sql, start, end, type);
		TokenizerBehavior::PushToken(start, end, type, token_unterminated);
	}
	void OnStatementEnd(idx_t pos) final {
		AddToken(";", pos, TokenType::TERMINATOR, TokenClass::OTHER);
	}
	void OnLastToken(TokenizeState state, std::string_view last_word, idx_t last_pos) final {
		unterminated |= state == TokenizeState::STRING_LITERAL || state == TokenizeState::QUOTED_IDENTIFIER;
		TokenizerBehavior::OnLastToken(state, last_word, last_pos);
	}
	void OnInvalidPrefixedInteger(idx_t start, idx_t end) final {
		invalid = true;
	}

	bool unterminated = false;
	bool invalid = false;
};

} // namespace

// This function strips unicode space characters from the query and replaces them with regular spaces
// See here for a list of unicode space characters - https://jkorpela.fi/chars/spaces.html
std::string_view Parser::StripUnicodeSpaces(std::string_view query_str, std::vector<char> &new_query) {
	const idx_t NBSP_LEN = 2;
	const idx_t USP_LEN = 3;
	idx_t pos = 0;
	unsigned char quote;
	string_t dollar_quote_tag;
	std::vector<UnicodeSpace> unicode_spaces;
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

std::string_view Parser::NormalizeSQLString(std::string_view query, std::vector<char> &stripped) {
	// Validate before strip: StripUnicodeSpaces walks multi-byte sequences and assumes valid UTF-8.
	if (ValidateUTF8Query(query) == irs::utf8_utils::UnicodeType::Ascii) {
		return query;
	}
	return StripUnicodeSpaces(query, stripped);
}

void Parser::ParseQuery(std::string_view query_p) {
	std::vector<char> stripped;
	const auto query = NormalizeSQLString(query_p, stripped);
	std::vector<MatcherToken> tokens;
	ParserTokenizerBehavior behavior(query, tokens);
	auto &tokenizer = CompiledGrammar::Base().GetTokenizer();
	tokenizer.TokenizeInput(behavior);
	TokenIterator token_iterator(tokens, tokenizer.literal_table);
	idx_t next_statement_offset = 0;
	while (auto statement = ParseNextStatement(token_iterator, query, next_statement_offset)) {
		statements.push_back(std::move(statement));
	}
}

static void VerifyCreateDepth(const CreateInfo &info, ExpressionDepthCheck &check) {
	const auto verify = [&](const auto &tree) {
		if (tree) {
			check.Verify(*tree);
		}
	};
	switch (info.kind) {
	case sdb::catalog::Kind::View:
		verify(info.Cast<CreateViewInfo>().query);
		break;
	case sdb::catalog::Kind::Index: {
		const auto &index = info.Cast<CreateIndexInfo>();
		for (const auto *keys : {&index.keys, &index.included}) {
			for (const auto &key : *keys) {
				verify(key.expression);
			}
		}
		verify(index.predicate);
		break;
	}
	case sdb::catalog::Kind::Function:
		for (const auto &overload : info.Cast<CreateFunctionInfo>().overloads) {
			std::visit(absl::Overload {[](std::string_view) {},
			                           [&](const std::shared_ptr<const ParsedExpression> &body) { verify(body); },
			                           [&](const std::vector<std::shared_ptr<const QueryNode>> &body) {
				                           for (const auto &query : body) {
					                           verify(query);
				                           }
			                           }},
			           overload.body);
		}
		break;
	case sdb::catalog::Kind::Table: {
		const auto &table = info.Cast<CreateTableInfo>();
		verify(table.query);
		for (const auto &column : table.columns) {
			verify(column.value);
		}
		for (const auto &constraint : table.constraints) {
			verify(constraint.check);
		}
		break;
	}
	default:
		break;
	}
}

static void VerifyStatementDepth(SQLStatement &statement, ExpressionDepthCheck &check) {
	const auto verify = [&](const auto &tree) {
		if (tree) {
			check.Verify(*tree);
		}
	};
	VisitQuery(statement, verify);
	switch (statement.type) {
	case StatementType::EXPLAIN_STATEMENT:
		VerifyStatementDepth(*statement.Cast<ExplainStatement>().stmt, check);
		break;
	case StatementType::PREPARE_STATEMENT:
		VerifyStatementDepth(*statement.Cast<PrepareStatement>().statement, check);
		break;
	case StatementType::COPY_STATEMENT: {
		auto &info = *statement.Cast<CopyStatement>().info;
		verify(info.select_statement);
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
	case StatementType::CREATE_STATEMENT:
		VerifyCreateDepth(*statement.Cast<CreateStatement>().info, check);
		break;
	default:
		break;
	}
}

static ParserException SyntaxError(const TokenIterator &token_iterator, idx_t max_token_index) {
	auto error_token_idx = std::min(max_token_index, token_iterator.Size() - 1);
	// Walk back past the EOI sentinel so the error message names a real token.
	if (error_token_idx > 0 &&
	    (token_iterator.GetToken(error_token_idx).type == TokenType::END_OF_INPUT ||
	     token_iterator.GetToken(error_token_idx).type == TokenType::END_OF_INPUT_AUTOCOMPLETE)) {
		error_token_idx--;
	}
	auto &error_token = token_iterator.GetToken(error_token_idx);
	return ParserException::SyntaxError(token_iterator.ToString(),
	                                    absl::StrCat("syntax error at or near \"", error_token.text, "\""),
	                                    QueryLocation(error_token.offset, error_token.text.size()));
}

std::unique_ptr<SQLStatement> Parser::ParseNextStatement(TokenIterator &token_iterator, std::string_view query,
                                                         idx_t &next_statement_offset) try {
	while (!token_iterator.AtEnd()) {
		parse_results.Reset();
		idx_t max_token_index = 0;
		auto match_result = MatchStatement(CompiledGrammar::Base().GetMatchProgram(), token_iterator, parse_results,
		                                   max_token_index);
		if (!match_result) {
			throw SyntaxError(token_iterator, max_token_index);
		}
		const auto statement_offset = SkipWhitespace(query, next_statement_offset);
		next_statement_offset =
		    token_iterator.AtEnd() ? query.size() : SkipWhitespace(query, token_iterator.ConsumedEndOffset());

		// TopLevelStatement <- Statement? (';'+ / EndOfInput)
		//   child 0: Optional<Statement>
		auto &stmt_opt = match_result->Cast<ListParseResult>().Child<OptionalParseResult>(0);
		if (!stmt_opt.HasResult()) {
			continue;
		}
		PEGTransformer transformer(options, token_iterator.Tokens());
		auto statement = transformer.Transform<std::unique_ptr<SQLStatement>>(stmt_opt.GetResult());
		transformer.RequireNoInto();

		const auto height = transformer.StatementHeight();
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
		statement->query = query.substr(statement_offset, next_statement_offset - statement_offset);
		statement->stmt_location = QueryLocation(0, statement->query.size());
		return statement;
	}
	return nullptr;
} catch (const OutOfMemoryException &ex) {
	throw OutOfMemoryException("While parsing SQL: %s", ErrorData(ex).RawMessage());
}

QueryCompleteness Parser::CheckCompleteness(std::string_view query) {
	std::vector<char> stripped;
	std::vector<MatcherToken> tokens;
	try {
		CompletenessTokenizerBehavior behavior(NormalizeSQLString(query, stripped), tokens);
		auto &grammar = CompiledGrammar::Base();
		auto &tokenizer = grammar.GetTokenizer();
		tokenizer.TokenizeInput(behavior);
		if (behavior.unterminated) {
			return QueryCompleteness::Unterminated;
		}
		if (behavior.invalid) {
			return QueryCompleteness::Complete;
		}
		if (tokens.size() < 2 || tokens[tokens.size() - 2].type != TokenType::TERMINATOR) {
			return QueryCompleteness::Incomplete;
		}
		TokenIterator token_iterator(tokens, tokenizer.literal_table);
		while (!token_iterator.AtEnd()) {
			parse_results.Reset();
			idx_t max_token_index = 0;
			if (!MatchStatement(grammar.GetMatchProgram(), token_iterator, parse_results, max_token_index)) {
				return max_token_index + 1 < token_iterator.Size() ? QueryCompleteness::Complete
				                                                   : QueryCompleteness::Incomplete;
			}
		}
	} catch (const std::exception &) {
		return QueryCompleteness::Complete;
	}
	return QueryCompleteness::Complete;
}

std::vector<SimplifiedToken> Parser::Tokenize(std::string_view query) {
	auto &grammar = CompiledGrammar::Base();
	auto &keyword_helper = grammar.GetKeywordHelper();
	std::vector<MatcherToken> tokens;
	HighlightTokenizerBehavior behavior(query, tokens);
	grammar.GetTokenizer().TokenizeInput(behavior);

	std::vector<SimplifiedToken> result;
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
		case TokenType::IDENTIFIER:
			simplified.type = keyword_helper.IsGrammarWord(token.text) ? SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD
			                                                           : SimplifiedTokenType::SIMPLIFIED_TOKEN_IDENTIFIER;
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

std::vector<SimplifiedToken> Parser::TokenizeError(std::string_view error_msg) {
	idx_t error_start = 0;
	idx_t error_end = error_msg.size();

	std::vector<SimplifiedToken> tokens;
	// find "XXX Error:" - this marks the start of the error message
	const auto error = error_msg.find("Error:");
	if (error != std::string::npos) {
		SimplifiedToken token;
		token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_EMPHASIS;
		token.start = 0;
		tokens.push_back(token);

		token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR;
		token.start = error + 6;
		tokens.push_back(token);

		error_start = error + 6;
	} else {
		SimplifiedToken token;
		token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR;
		token.start = 0;
		tokens.push_back(token);
	}

	// find "LINE (number)" - this marks the end of the message
	const auto line_pos = error_msg.find("\nLINE ");
	if (line_pos != std::string::npos) {
		// tokenize between
		error_end = line_pos;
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
	if (line_pos != std::string::npos) {
		SimplifiedToken token;
		token.start = line_pos + 1;
		token.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_EMPHASIS;
		tokens.push_back(token);

		// tokenize the LINE part
		idx_t query_start;
		for (query_start = line_pos + 6; query_start < error_msg.size(); query_start++) {
			if (error_msg[query_start] != ':' && !absl::ascii_isdigit(error_msg[query_start])) {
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
						caret_position = i - caret_start - ((query_start - line_pos) - 1);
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

std::vector<ParserKeyword> Parser::KeywordList() {
	return CompiledGrammar::Base().GetKeywordHelper().KeywordList();
}

[[noreturn]] static void ThrowSyntaxError(std::string_view why) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(why));
}

std::unique_ptr<QueryNode> Parser::ParseSelectNode(std::string_view query) {
	Parser parser(options);
	parser.ParseQuery(query);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		ThrowSyntaxError("Expected a single SELECT statement");
	}
	return std::move(parser.statements[0]->Cast<SelectStatement>().node);
}

std::vector<std::unique_ptr<ParsedExpression>> Parser::ParseExpressionList(std::string_view select_list) {
	const auto query = ParseSelectNode(absl::StrCat("SELECT ", select_list));
	if (query->type != QueryNodeType::SELECT_NODE) {
		ThrowSyntaxError("Expected a single SELECT node");
	}
	auto &select = query->Cast<SelectNode>();
	if (!select.modifiers.empty()) {
		ThrowSyntaxError("Cannot have any modifiers in the expression list");
	}
	if (select.where_clause) {
		ThrowSyntaxError("Cannot have a WHERE clause in the expression list");
	}
	if (!select.groups.group_expressions.empty()) {
		ThrowSyntaxError("Cannot have a GROUP BY clause in the expression list");
	}
	if (select.having) {
		ThrowSyntaxError("Cannot have a HAVING clause in the expression list");
	}
	if (select.qualify) {
		ThrowSyntaxError("Cannot have a QUALIFY clause in the expression list");
	}
	if (select.sample) {
		ThrowSyntaxError("Cannot have a SAMPLE clause in the expression list");
	}
	return std::move(select.select_list);
}

std::unique_ptr<ParsedExpression> Parser::ParseSingleExpression(std::string_view expression) {
	auto expressions = ParseExpressionList(expression);
	if (expressions.size() != 1) {
		ThrowSyntaxError("Expected a single expression");
	}
	return std::move(expressions[0]);
}

std::vector<OrderByNode> Parser::ParseOrderList(std::string_view select_list) {
	const auto query = ParseSelectNode(absl::StrCat("SELECT * FROM tbl ORDER BY ", select_list));
	auto &modifiers = query->modifiers;
	if (modifiers.size() != 1 || modifiers[0]->type != ResultModifierType::ORDER_MODIFIER) {
		ThrowSyntaxError("Expected a single ORDER clause");
	}
	return std::move(modifiers[0]->Cast<OrderModifier>().orders);
}

LogicalType Parser::ParseType(std::string_view type) {
	const auto expressions = ParseExpressionList(absl::StrCat("CAST(NULL AS ", type, ")"));
	if (expressions.size() != 1 || expressions[0]->GetExpressionClass() != ExpressionClass::CAST) {
		ThrowSyntaxError("Expected a single type");
	}
	return LogicalType::UNBOUND(expressions[0]->Cast<CastExpression>().TargetType().Copy());
}

} // namespace duckdb
