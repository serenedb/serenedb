#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"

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
#include "iresearch/utils/utf8_utils.hpp"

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

Parser::Parser(const ParserOptions &options_p) : options(options_p), parse_results(ArenaMemory(options)) {
}

Parser::~Parser() = default;

ParserOptions ParserOptions::Builtin() {
	return ParserOptions();
}

Parser Parser::GetBuiltinParser() {
	return Parser(ParserOptions::Builtin());
}

const CompiledGrammar &Parser::GetGrammar() const {
	return options.grammar ? *options.grammar : CompiledGrammar::Base();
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
	auto &tokenizer = GetGrammar().GetTokenizer();
	tokenizer.TokenizeInput(behavior);
	TokenIterator token_iterator(tokens, tokenizer.literal_table);
	idx_t next_statement_offset = 0;
	while (auto statement = ParseNextStatement(token_iterator, query, next_statement_offset)) {
		statements.push_back(std::move(statement));
	}
}

static void VerifyStatementDepth(SQLStatement &statement, ExpressionDepthCheck &check) {
	auto verify = [&](std::unique_ptr<ParsedExpression> &expr) {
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
		auto match_result = MatchStatement(GetGrammar().GetMatchProgram(), token_iterator, parse_results,
		                                   options.identifier_case_mode, max_token_index);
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
		if (!transformer.pivot_entries.empty()) {
			statement = transformer.CreatePivotStatement(std::move(statement));
			// Unpacking discards the wrapper, so the parts keep their map; the wrapper carries it for introspection.
			statement->named_param_map = transformer.named_parameter_map;
		}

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
		if (statement->type == StatementType::CREATE_STATEMENT) {
			statement->Cast<CreateStatement>().info->sql = statement->query;
		}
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
		auto &grammar = GetGrammar();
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
			if (!MatchStatement(grammar.GetMatchProgram(), token_iterator, parse_results, options.identifier_case_mode,
			                    max_token_index)) {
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

std::unique_ptr<QueryNode> Parser::ParseSelectNode(std::string_view query) {
	Parser parser(options);
	parser.ParseQuery(query);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw InternalException("Expected a single select statement");
	}
	return std::move(parser.statements[0]->Cast<SelectStatement>().node);
}

std::vector<std::unique_ptr<ParsedExpression>> Parser::ParseExpressionList(std::string_view select_list) {
	// construct a mock query prefixed with SELECT
	std::string mock_query = absl::StrCat("SELECT ", select_list);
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

std::unique_ptr<ParsedExpression> Parser::ParseSingleExpression(std::string_view expression) {
	auto expressions = ParseExpressionList(expression);
	if (expressions.size() != 1) {
		throw InternalException("Expected a single expression");
	}
	return std::move(expressions[0]);
}

std::vector<OrderByNode> Parser::ParseOrderList(std::string_view select_list) {
	// construct a mock query
	std::string mock_query = absl::StrCat("SELECT * FROM tbl ORDER BY ", select_list);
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

ColumnList Parser::ParseColumnList(std::string_view column_list) {
	std::string mock_query = absl::StrCat("CREATE TABLE tbl (", column_list, ")");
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

} // namespace duckdb
