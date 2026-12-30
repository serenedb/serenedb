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

#include "server/parser/peg/tokenizer/tokenizer.hpp"

namespace duckdb {

class ParserTokenizerBehavior : public TokenizerBehavior {
 public:
  ParserTokenizerBehavior(std::string_view sql,
                          std::vector<MatcherToken>& tokens)
    : TokenizerBehavior(sql, tokens) {}
  ~ParserTokenizerBehavior() override = default;

  void PushToken(idx_t start, idx_t end, TokenType type,
                 bool unterminated = false) override;
  void OnStatementEnd(idx_t pos) override;
  void OnLastToken(TokenizeState state, std::string_view last_word,
                   idx_t last_pos) override;
  void OnInvalidPrefixedInteger(idx_t start, idx_t end) override;
  void OnMarkedName(idx_t start) override;

  static bool IsEmptyQuotedIdentifier(std::string_view sql, idx_t start,
                                      idx_t end, TokenType type);

 private:
  void CheckName(idx_t start, idx_t end);
};

}  // namespace duckdb
