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

#pragma once

#include "iresearch/parser/peg/tokenizer/tokenizer.hpp"

namespace duckdb {

class HighlightTokenizerBehavior : public TokenizerBehavior {
 public:
  HighlightTokenizerBehavior(std::string_view sql,
                             std::vector<MatcherToken>& tokens);
  ~HighlightTokenizerBehavior() override = default;

  void PushToken(idx_t start, idx_t end, TokenType type,
                 bool unterminated) override;
  void OnStatementEnd(idx_t pos) override;
};

}  // namespace duckdb
