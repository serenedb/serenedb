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

#include "server/parser/token_iterator.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

TokenIterator::TokenIterator(std::vector<MatcherToken>& tokens_p,
                             const GrammarLiteralTable& literals)
  : tokens(tokens_p), literal_table_id(literals.CacheId()) {}

bool TokenIterator::AtEnd() const {
  auto current = Current();
  return !current || current->type == TokenType::END_OF_INPUT;
}

std::span<MatcherToken> TokenIterator::TokensFor(
  const GrammarLiteralTable& literals) {
  if (literal_table_id != literals.CacheId()) {
    for (auto& token : tokens.subspan(position)) {
      if (!token.text.empty()) {
        token.symbol =
          TokenSymbol::Of(literals.Lookup(token.text), token.token_class);
      }
    }
    literal_table_id = literals.CacheId();
  }
  return tokens;
}

void TokenIterator::ThrowOutOfRange(idx_t index) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Token index ", index, " is out of range (size ",
                          tokens.size(), ")"));
}

std::string TokenIterator::ToString() const {
  std::string result;
  for (auto& token : tokens) {
    absl::StrAppend(&result, token.text, " ");
  }
  return result;
}

}  // namespace duckdb
