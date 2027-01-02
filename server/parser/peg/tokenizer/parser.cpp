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

#include "server/parser/peg/tokenizer/parser.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <string>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/marked_name.hpp"
#include "server/parser/peg/matcher/matcher.hpp"
#include "server/parser/peg/special_string_utils.hpp"

namespace duckdb {

bool ParserTokenizerBehavior::IsEmptyQuotedIdentifier(std::string_view sql,
                                                      idx_t start, idx_t end,
                                                      TokenType type) {
  return type == TokenType::IDENTIFIER && end == start + 2 &&
         sql.substr(start, 2) == "\"\"";
}

void ParserTokenizerBehavior::PushToken(idx_t start, idx_t end, TokenType type,
                                        bool unterminated) {
  if (type == TokenType::COMMENT && unterminated) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("unterminated /* comment at or near \"",
                            sql.substr(start, end - start), "\""),
                    CURSOR_POS(QueryLocation(start, 0)));
  }
  if (type == TokenType::STRING_LITERAL && unterminated) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("unterminated dollar-quoted string at or near \"",
                            sql.substr(start, end - start), "\""),
                    CURSOR_POS(QueryLocation(start, 0)));
  }
  if (type == TokenType::IDENTIFIER) {
    CheckName(start, end);
  }
  TokenizerBehavior::PushToken(start, end, type, unterminated);
}

void ParserTokenizerBehavior::CheckName(idx_t start, idx_t end) {
  auto name = sql.substr(start, end - start);
  std::string decoded;
  if (HasUnicodePrefix(name)) {
    decoded.resize(name.size());
    decoded.resize(ParseResultAllocator::CopyUnicode(name, decoded.data()));
    name = decoded;
  } else if (name.starts_with('"')) {
    name = name.substr(1, name.size() - 2);
  }
  if (name.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("zero-length delimited identifier"),
                    CURSOR_POS(QueryLocation(start, 0)));
  }
  if (IsMarkedName(name)) {
    OnMarkedName(start);
  }
}

void ParserTokenizerBehavior::OnStatementEnd(idx_t pos) {
  // Always emit ';' as a TERMINATOR token so the grammar can consume it.
  // Statement boundaries are determined by the PEG grammar (TopLevelStatement
  // rule), not the tokenizer.
  AddToken(";", pos, TokenType::TERMINATOR, TokenClass::OTHER);
}

void ParserTokenizerBehavior::OnLastToken(TokenizeState state,
                                          std::string_view last_word,
                                          idx_t last_pos) {
  switch (state) {
    case TokenizeState::STRING_LITERAL:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("unterminated string literal"),
                      CURSOR_POS(QueryLocation(last_pos, 0)));
    case TokenizeState::QUOTED_IDENTIFIER:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("unterminated quoted identifier"),
                      CURSOR_POS(QueryLocation(last_pos, 0)));
    default:
      break;
  }
  TokenizerBehavior::OnLastToken(state, last_word, last_pos);
}

void ParserTokenizerBehavior::OnMarkedName(idx_t start) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("a name can't start with U+FFFE or U+FFFF"),
                  CURSOR_POS(QueryLocation(start, 0)));
}

void ParserTokenizerBehavior::OnInvalidPrefixedInteger(idx_t start, idx_t end) {
  const auto text = sql.substr(start, end - start);
  if (text.size() == 2 || (text.size() == 3 && text[2] == '_')) {
    const auto prefix = absl::ascii_tolower(text[1]);
    const auto base = prefix == 'x'   ? "hexadecimal"
                      : prefix == 'o' ? "octal"
                                      : "binary";
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("invalid ", base, " integer at or near \"", text, "\""),
      CURSOR_POS(QueryLocation(start, 0)));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG("trailing junk after numeric literal at or near \"", text, "\""),
    CURSOR_POS(QueryLocation(start, 0)));
}

}  // namespace duckdb
