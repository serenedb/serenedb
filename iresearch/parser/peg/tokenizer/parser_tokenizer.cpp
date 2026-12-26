////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parser/peg/tokenizer/parser_tokenizer.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/marked_name.hpp"

namespace duckdb {

bool ParserTokenizerBehavior::IsEmptyQuotedIdentifier(std::string_view sql,
                                                      idx_t start, idx_t end,
                                                      TokenType type) {
  return type == TokenType::IDENTIFIER && end == start + 2 &&
         sql.substr(start, 2) == "\"\"";
}

ParserTokenizerBehavior::ParserTokenizerBehavior(
  std::string_view sql, std::vector<MatcherToken>& tokens)
  : TokenizerBehavior(sql, tokens) {}

void ParserTokenizerBehavior::PushToken(idx_t start, idx_t end, TokenType type,
                                        bool unterminated) {
  if (type == TokenType::COMMENT && unterminated) {
    throw ParserException::SyntaxError(
      sql,
      absl::StrCat("unterminated /* comment at or near \"",
                   sql.substr(start, end - start), "\""),
      optional_idx(start));
  }
  if (IsEmptyQuotedIdentifier(sql, start, end, type)) {
    throw ParserException::SyntaxError(sql, "zero-length delimited identifier",
                                       optional_idx(start));
  }
  if (type == TokenType::IDENTIFIER &&
      IsMarkedName(sql.substr(start + 1, end - start - 1))) {
    OnMarkedName(start);
  }
  TokenizerBehavior::PushToken(start, end, type, unterminated);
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
      throw ParserException::SyntaxError(sql, "unterminated string literal",
                                         optional_idx(last_pos));
    case TokenizeState::QUOTED_IDENTIFIER:
      throw ParserException::SyntaxError(sql, "unterminated quoted identifier",
                                         optional_idx(last_pos));
    default:
      break;
  }
  TokenizerBehavior::OnLastToken(state, last_word, last_pos);
}

void ParserTokenizerBehavior::OnMarkedName(idx_t start) {
  throw ParserException::SyntaxError(
    sql, "a name can't start with U+FFFE or U+FFFF", optional_idx(start));
}

void ParserTokenizerBehavior::OnInvalidPrefixedInteger(idx_t start, idx_t end) {
  const auto text = sql.substr(start, end - start);
  if (text.size() == 2 || (text.size() == 3 && text[2] == '_')) {
    const auto prefix = absl::ascii_tolower(text[1]);
    const auto base = prefix == 'x'   ? "hexadecimal"
                      : prefix == 'o' ? "octal"
                                      : "binary";
    throw ParserException::SyntaxError(
      sql, absl::StrCat("invalid ", base, " integer at or near \"", text, "\""),
      optional_idx(start));
  }
  throw ParserException::SyntaxError(
    sql,
    absl::StrCat("trailing junk after numeric literal at or near \"", text,
                 "\""),
    optional_idx(start));
}

}  // namespace duckdb
