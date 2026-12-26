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

#include "iresearch/parser/peg/tokenizer/highlight_tokenizer.hpp"

namespace duckdb {

HighlightTokenizerBehavior::HighlightTokenizerBehavior(
  std::string_view sql, std::vector<MatcherToken>& tokens)
  : TokenizerBehavior(sql, tokens) {}

void HighlightTokenizerBehavior::PushToken(idx_t start, idx_t end,
                                           TokenType type, bool unterminated) {
  const auto text = sql.substr(start, end - start);
  AddToken(text, start, type,
           unterminated ? TokenClass::UNTERMINATED
                        : Tokenizer::GetTokenClass(type, text));
}

void HighlightTokenizerBehavior::OnStatementEnd(idx_t pos) {
  AddToken(";", pos, TokenType::TERMINATOR, TokenClass::OTHER);
}

}  // namespace duckdb
