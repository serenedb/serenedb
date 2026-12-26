////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <limits>
#include <string_view>

#include "iresearch/parser/peg/literal_info.hpp"
#include "iresearch/parser/peg/token_type.hpp"

namespace duckdb {

enum class TokenClass : uint8_t {
  OTHER,
  WORD,
  NUMBER,
  OPERATOR,
  PREFIXED_STRING,
  PLAIN_STRING,
  UNTERMINATED,
};

struct TokenSymbol {
  static constexpr uint16_t END_OF_INPUT =
    static_cast<uint16_t>(TokenClass::UNTERMINATED) + 1;
  static constexpr uint16_t AUTOCOMPLETE_CURSOR = END_OF_INPUT + 1;
  static constexpr uint16_t PAST_THE_END = AUTOCOMPLETE_CURSOR + 1;
  static constexpr uint16_t MAX_LITERAL_ID =
    std::numeric_limits<uint16_t>::max() - PAST_THE_END;

  static uint16_t FromLiteral(uint16_t literal_id) {
    return PAST_THE_END + literal_id;
  }
  static uint16_t Of(LiteralInfo literal, TokenClass token_class) {
    return literal.LiteralId() ? FromLiteral(literal.LiteralId())
                               : static_cast<uint16_t>(token_class);
  }
};

struct MatcherToken {
  MatcherToken(std::string_view text_p, idx_t offset_p, uint16_t symbol_p,
               TokenType type_p, TokenClass token_class_p)
    : text(text_p),
      offset(offset_p),
      symbol(symbol_p),
      type(type_p),
      token_class(token_class_p) {}
  MatcherToken(idx_t offset_p, TokenType sentinel)
    : offset(offset_p),
      symbol(sentinel == TokenType::END_OF_INPUT
               ? TokenSymbol::END_OF_INPUT
               : TokenSymbol::AUTOCOMPLETE_CURSOR),
      type(sentinel) {}

  std::string_view text;
  idx_t offset;
  uint16_t symbol;
  TokenType type;
  TokenClass token_class = TokenClass::OTHER;
  bool continues_string = false;
};

}  // namespace duckdb
