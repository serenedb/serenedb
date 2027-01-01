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

#include <memory>
#include <span>
#include <vector>

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/parser/peg/keywords/grammar_literal_table.hpp"
#include "server/parser/peg/matcher/token.hpp"

namespace duckdb {

class TokenIterator {
 public:
  TokenIterator(std::vector<MatcherToken>& tokens,
                const GrammarLiteralTable& literals);
  TokenIterator(const TokenIterator& other) = default;
  TokenIterator& operator=(const TokenIterator&) = delete;

  bool AtEnd() const;
  idx_t Position() const { return position; }
  idx_t Size() const { return tokens.size(); }
  idx_t ConsumedEndOffset() const {
    auto& last_token = tokens[position - 1];
    return last_token.offset + last_token.text.size();
  }

  optional_ptr<const MatcherToken> Current() const {
    if (position >= tokens.size()) {
      return nullptr;
    }
    return tokens[position];
  }
  std::span<const MatcherToken> Tokens() const { return tokens; }
  const MatcherToken& GetToken(idx_t index) const {
    if (index >= tokens.size()) {
      ThrowOutOfRange(index);
    }
    return tokens[index];
  }
  void SetPosition(idx_t position_p) {
    if (position_p > tokens.size()) {
      ThrowOutOfRange(position_p);
    }
    position = position_p;
  }

  std::span<MatcherToken> TokensFor(const GrammarLiteralTable& literals);

  std::string ToString() const;

 private:
  [[noreturn]] void ThrowOutOfRange(idx_t index) const;

 private:
  std::span<MatcherToken> tokens;
  idx_t position = 0;
  uint32_t literal_table_id;
};

}  // namespace duckdb
