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

#include "server/parser/parser.hpp"

#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression_depth_check.hpp"
#include "server/parser/group_by_node.hpp"
#include "server/parser/info/create_function.hpp"
#include "server/parser/info/create_index.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/info/create_view.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/peg/tokenizer/highlight.hpp"
#include "server/parser/peg/tokenizer/parser.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/call.hpp"
#include "server/parser/statement/copy.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/execute.hpp"
#include "server/parser/statement/explain.hpp"
#include "server/parser/statement/prepare.hpp"
#include "server/parser/statement/set.hpp"
#include "server/parser/statement/visit_query.hpp"
#include "server/parser/tableref/expression_list.hpp"
#include "server/parser/token_iterator.hpp"
#include "server/parser/unbound_type.hpp"

namespace duckdb {
namespace {

Allocator& ArenaMemory(ParserOptions& options) {
  return options.context ? BufferAllocator::Get(*options.context)
                         : Allocator::DefaultAllocator();
}

}  // namespace

Parser::Parser(ParserOptions options_p)
  : options(options_p), parse_results(ArenaMemory(options)) {}

Parser::Parser(ClientContext& context)
  : Parser{ParserOptions{.division = Division::BySetting, .context = context}} {
}

Parser Parser::GetBuiltinParser() { return Parser(ParserOptions{}); }

//! Throw if `query` contains invalid UTF-8, so the tokenizer never reads past
//! bad bytes (a bad-byte query can otherwise recurse the tokenizer -- see
//! ossfuzz clusterfuzz-test-24).
void Parser::VerifyUTF8(std::string_view query) {
  irs::utf8_utils::UnicodeInvalidReason reason =
    irs::utf8_utils::UnicodeInvalidReason::InvalidUnicode;
  size_t invalid_pos = 0;
  if (irs::utf8_utils::Analyze(query.data(), query.size(), &reason,
                               &invalid_pos) !=
      irs::utf8_utils::UnicodeType::Invalid) {
    return;
  }
  const char* reason_str =
    reason == irs::utf8_utils::UnicodeInvalidReason::ByteMismatch
      ? "byte sequence mismatch"
      : "invalid unicode";
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
    ERR_MSG("Invalid UTF-8 in query (", reason_str, ")"),
    CURSOR_POS(QueryLocation(NumericCast<idx_t>(invalid_pos), 0)));
}

namespace {

class CompletenessTokenizerBehavior final : public TokenizerBehavior {
 public:
  using TokenizerBehavior::TokenizerBehavior;

  void PushToken(idx_t start, idx_t end, TokenType type,
                 bool token_unterminated) final {
    unterminated |= token_unterminated;
    invalid |=
      ParserTokenizerBehavior::IsEmptyQuotedIdentifier(sql, start, end, type);
    TokenizerBehavior::PushToken(start, end, type, token_unterminated);
  }
  void OnStatementEnd(idx_t pos) final {
    AddToken(";", pos, TokenType::TERMINATOR, TokenClass::OTHER);
  }
  void OnLastToken(TokenizeState state, std::string_view last_word,
                   idx_t last_pos) final {
    unterminated |= state == TokenizeState::STRING_LITERAL ||
                    state == TokenizeState::QUOTED_IDENTIFIER;
    TokenizerBehavior::OnLastToken(state, last_word, last_pos);
  }
  void OnInvalidPrefixedInteger(idx_t start, idx_t end) final {
    invalid = true;
  }

  bool unterminated = false;
  bool invalid = false;
};

}  // namespace

TokenIterator Parser::Tokenize(std::string_view query,
                               std::vector<MatcherToken>& tokens) {
  VerifyUTF8(query);
  ParserTokenizerBehavior behavior(query, tokens);
  auto& tokenizer = CompiledGrammar::Base().GetTokenizer();
  tokenizer.TokenizeInput(behavior);
  return {tokens, tokenizer.literal_table};
}

void Parser::ParseQuery(std::string_view query) {
  std::vector<MatcherToken> tokens;
  auto token_iterator = Tokenize(query, tokens);
  idx_t next_statement_offset = 0;
  while (auto statement =
           ParseNextStatement(token_iterator, query, next_statement_offset)) {
    statements.push_back(std::move(statement));
  }
}

static void VerifyCreateDepth(const CreateInfo& info,
                              ExpressionDepthCheck& check) {
  const auto verify = [&](const auto& tree) {
    if (tree) {
      check.Verify(*tree);
    }
  };
  switch (info.kind) {
    case sdb::catalog::Kind::View:
      verify(downCast<CreateViewInfo>(info).query);
      break;
    case sdb::catalog::Kind::Index: {
      const auto& index = downCast<CreateIndexInfo>(info);
      for (const auto* keys : {&index.keys, &index.included}) {
        for (const auto& key : *keys) {
          verify(key.expression);
        }
      }
      verify(index.predicate);
      break;
    }
    case sdb::catalog::Kind::Function:
      for (const auto& overload :
           downCast<CreateFunctionInfo>(info).overloads) {
        std::visit(
          absl::Overload{
            [](std::string_view) {},
            [&](const std::shared_ptr<const ParsedExpression>& body) {
              verify(body);
            },
            [&](const std::vector<std::shared_ptr<const QueryNode>>& body) {
              for (const auto& query : body) {
                verify(query);
              }
            }},
          overload.body);
      }
      break;
    case sdb::catalog::Kind::Table: {
      const auto& table = downCast<CreateTableInfo>(info);
      verify(table.query);
      for (const auto& column : table.columns) {
        verify(column.value);
      }
      for (const auto& constraint : table.constraints) {
        verify(constraint.check);
      }
      break;
    }
    default:
      break;
  }
}

static void VerifyStatementDepth(SQLStatement& statement,
                                 ExpressionDepthCheck& check) {
  const auto verify = [&](const auto& tree) {
    if (tree) {
      check.Verify(*tree);
    }
  };
  VisitQuery(statement, verify);
  switch (statement.type) {
    case StatementType::EXPLAIN_STATEMENT:
      VerifyStatementDepth(*downCast<ExplainStatement>(statement).stmt, check);
      break;
    case StatementType::PREPARE_STATEMENT:
      VerifyStatementDepth(*downCast<PrepareStatement>(statement).statement,
                           check);
      break;
    case StatementType::COPY_STATEMENT: {
      auto& info = *downCast<CopyStatement>(statement).info;
      verify(info.select_statement);
      verify(info.file_path_expression);
      for (auto& option : info.parsed_options) {
        verify(option.second);
      }
      break;
    }
    case StatementType::SET_STATEMENT: {
      auto& set = downCast<SetStatement>(statement);
      if (set.set_type == SetType::SET) {
        verify(downCast<SetVariableStatement>(set).value);
      }
      break;
    }
    case StatementType::CALL_STATEMENT:
      verify(downCast<CallStatement>(statement).function);
      break;
    case StatementType::EXECUTE_STATEMENT:
      for (auto& value : downCast<ExecuteStatement>(statement).named_values) {
        verify(value.second);
      }
      break;
    case StatementType::CREATE_STATEMENT:
      VerifyCreateDepth(*downCast<CreateStatement>(statement).info, check);
      break;
    default:
      break;
  }
}

[[noreturn]] static void ThrowSyntaxError(const TokenIterator& token_iterator,
                                          idx_t max_token_index) {
  auto error_token_idx = std::min(max_token_index, token_iterator.Size() - 1);
  // Walk back past the EOI sentinel so the error message names a real token.
  if (error_token_idx > 0 && token_iterator.GetToken(error_token_idx).type ==
                               TokenType::END_OF_INPUT) {
    error_token_idx--;
  }
  auto& error_token = token_iterator.GetToken(error_token_idx);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG("syntax error at or near \"", error_token.text, "\""),
    CURSOR_POS(QueryLocation(error_token.offset, error_token.text.size())));
}

std::unique_ptr<SQLStatement> Parser::ParseNextStatement(
  TokenIterator& token_iterator, std::string_view query,
  idx_t& next_statement_offset) try {
  while (!token_iterator.AtEnd()) {
    parse_results.Reset();
    idx_t max_token_index = 0;
    auto match_result =
      MatchStatement(CompiledGrammar::Base().GetMatchProgram(), token_iterator,
                     parse_results, max_token_index);
    if (!match_result) {
      ThrowSyntaxError(token_iterator, max_token_index);
    }
    const auto statement_offset =
      Tokenizer::SkipWhitespace(query, next_statement_offset);
    next_statement_offset =
      token_iterator.AtEnd()
        ? query.size()
        : Tokenizer::SkipWhitespace(query, token_iterator.ConsumedEndOffset());

    // TopLevelStatement <- Statement? (';'+ / EndOfInput)
    //   child 0: Optional<Statement>
    auto& stmt_opt =
      downCast<ListParseResult>(*match_result).Child<OptionalParseResult>(0);
    if (!stmt_opt.HasResult()) {
      continue;
    }
    PEGTransformer transformer(options, token_iterator.Tokens());
    auto statement = transformer.Transform<std::unique_ptr<SQLStatement>>(
      stmt_opt.GetResult());
    transformer.RequireNoInto();

    const auto height = transformer.StatementHeight();
    if (height > SHALLOW_STATEMENT_HEIGHT) {
      ExpressionDepthCheck check;
      VerifyStatementDepth(*statement, check);
    } else {
#ifdef DEBUG
      if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
        ExpressionDepthCheck measure;
        VerifyStatementDepth(*statement, measure);
        D_ASSERT(measure.deepest <= height);
      }
#endif
    }
    statement->query =
      query.substr(statement_offset, next_statement_offset - statement_offset);
    statement->stmt_location = QueryLocation(0, statement->query.size());
    return statement;
  }
  return nullptr;
} catch (const irs::OutOfMemory& error) {
  irs::pg::ThrowWithContext("While parsing SQL", error);
}

QueryCompleteness Parser::CheckCompleteness(std::string_view query) {
  std::vector<MatcherToken> tokens;
  try {
    VerifyUTF8(query);
    CompletenessTokenizerBehavior behavior(query, tokens);
    auto& grammar = CompiledGrammar::Base();
    auto& tokenizer = grammar.GetTokenizer();
    tokenizer.TokenizeInput(behavior);
    if (behavior.unterminated) {
      return QueryCompleteness::Unterminated;
    }
    if (behavior.invalid) {
      return QueryCompleteness::Complete;
    }
    if (tokens.size() < 2 ||
        tokens[tokens.size() - 2].type != TokenType::TERMINATOR) {
      return QueryCompleteness::Incomplete;
    }
    TokenIterator token_iterator(tokens, tokenizer.literal_table);
    while (!token_iterator.AtEnd()) {
      parse_results.Reset();
      idx_t max_token_index = 0;
      if (!MatchStatement(grammar.GetMatchProgram(), token_iterator,
                          parse_results, max_token_index)) {
        return max_token_index + 1 < token_iterator.Size()
                 ? QueryCompleteness::Complete
                 : QueryCompleteness::Incomplete;
      }
    }
  } catch (const irs::SqlError&) {
    return QueryCompleteness::Complete;
  }
  return QueryCompleteness::Complete;
}

std::vector<SimplifiedToken> Parser::Tokenize(std::string_view query) {
  auto& grammar = CompiledGrammar::Base();
  auto& keyword_helper = grammar.GetKeywordHelper();
  std::vector<MatcherToken> tokens;
  HighlightTokenizerBehavior behavior(query, tokens);
  grammar.GetTokenizer().TokenizeInput(behavior);

  std::vector<SimplifiedToken> result;
  result.reserve(tokens.size());
  for (auto& token : tokens) {
    if (token.type == TokenType::END_OF_INPUT ||
        token.type == TokenType::END_OF_INPUT_AUTOCOMPLETE) {
      continue;
    }
    SimplifiedToken simplified;
    simplified.start = token.offset;
    switch (token.type) {
      case TokenType::KEYWORD:
        simplified.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD;
        break;
      case TokenType::IDENTIFIER:
        simplified.type = keyword_helper.IsGrammarWord(token.text)
                            ? SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD
                            : SimplifiedTokenType::SIMPLIFIED_TOKEN_IDENTIFIER;
        break;
      case TokenType::STRING_LITERAL:
        simplified.type = SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT;
        break;
      case TokenType::NUMBER_LITERAL:
        simplified.type =
          SimplifiedTokenType::SIMPLIFIED_TOKEN_NUMERIC_CONSTANT;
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
    for (query_start = line_pos + 6; query_start < error_msg.size();
         query_start++) {
      if (error_msg[query_start] != ':' &&
          !absl::ascii_isdigit(error_msg[query_start])) {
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
      auto query_tokens =
        Tokenize(error_msg.substr(query_start, query_end - query_start));
      for (auto& query_token : query_tokens) {
        if (place_caret) {
          // find the caret position and highlight the identifier it points to
          if (query_token.start >= caret_position) {
            // we need to place the caret here
            query_token.start = query_start + caret_position;
            query_token.type =
              SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_EMPHASIS;
            tokens.push_back(query_token);

            place_caret = false;
            continue;
          }
        }
        switch (query_token.type) {
          case SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD:
            query_token.type =
              SimplifiedTokenType::SIMPLIFIED_TOKEN_ERROR_EMPHASIS;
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
  if (parser.statements.size() != 1 ||
      parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
    ThrowSyntaxError("Expected a single SELECT statement");
  }
  return std::move(downCast<SelectStatement>(*parser.statements[0]).node);
}

std::vector<std::unique_ptr<ParsedExpression>> Parser::ParseExpressionList(
  std::string_view select_list) {
  const auto query = ParseSelectNode(absl::StrCat("SELECT ", select_list));
  if (query->type != QueryNodeType::SELECT_NODE) {
    ThrowSyntaxError("Expected a single SELECT node");
  }
  auto& select = downCast<SelectNode>(*query);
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

std::unique_ptr<ParsedExpression> Parser::ParseSingleExpression(
  std::string_view expression) {
  auto expressions = ParseExpressionList(expression);
  if (expressions.size() != 1) {
    ThrowSyntaxError("Expected a single expression");
  }
  return std::move(expressions[0]);
}

std::vector<OrderByNode> Parser::ParseOrderList(std::string_view select_list) {
  const auto query =
    ParseSelectNode(absl::StrCat("SELECT * FROM tbl ORDER BY ", select_list));
  auto& modifiers = query->modifiers;
  if (modifiers.size() != 1 ||
      modifiers[0]->type != ResultModifierType::ORDER_MODIFIER) {
    ThrowSyntaxError("Expected a single ORDER clause");
  }
  return std::move(downCast<OrderModifier>(*modifiers[0]).orders);
}

LogicalType Parser::ParseType(std::string_view type) {
  const auto expressions =
    ParseExpressionList(absl::StrCat("CAST(NULL AS ", type, ")"));
  if (expressions.size() != 1 ||
      expressions[0]->GetExpressionClass() != ExpressionClass::CAST) {
    ThrowSyntaxError("Expected a single type");
  }
  return UnboundType::Of(
    downCast<CastExpression>(*expressions[0]).TargetType().Copy());
}

}  // namespace duckdb
