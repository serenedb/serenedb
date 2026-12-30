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

#include <absl/strings/ascii.h>

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/parser/peg/keywords/keywords.hpp"
#include "server/parser/peg/matcher/token.hpp"
#include "server/parser/peg/token_type.hpp"

namespace duckdb {

enum class TokenizeState {
  STANDARD = 0,
  SINGLE_LINE_COMMENT,
  MULTI_LINE_COMMENT,
  QUOTED_IDENTIFIER,
  STRING_LITERAL,
  KEYWORD,
  NUMERIC,
  OPERATOR,
  DOLLAR_QUOTED_STRING,
};

enum class StandardByteClass : uint8_t {
  SPACE,
  UNICODE_SPACE,
  STRING_QUOTE,
  QUOTED_IDENTIFIER,
  SEMICOLON,
  DOLLAR,
  MINUS,
  SLASH,
  COLON,
  HASH_OPERATOR,
  SINGLE_BYTE_OPERATOR,
  NUMBER,
  SPECIAL_STRING_PREFIX,
  OPERATOR,
  WORD,
};

class Tokenizer;

class TokenizerBehavior {
 public:
  TokenizerBehavior(std::string_view sql, std::vector<MatcherToken>& tokens)
    : sql(sql), tokens(tokens) {}
  virtual ~TokenizerBehavior() = default;

 public:
  virtual void PushToken(idx_t start, idx_t end, TokenType type,
                         bool unterminated = false);
  virtual void OnStatementEnd(idx_t pos);
  virtual void OnLastToken(TokenizeState state, std::string_view last_word,
                           idx_t last_pos);
  virtual void OnInvalidPrefixedInteger(idx_t start, idx_t end) {}
  virtual void OnMarkedName(idx_t start) {}

  //! Sentinel appended at the end of the token vector on a clean exit. Override
  //! to return `END_OF_INPUT_AUTOCOMPLETE` for autocomplete behavior. Dirty
  //! exits (unterminated comment / dollar-quote) always append `END_OF_INPUT`
  //! regardless of this hook.
  virtual TokenType GetTerminator() const { return TokenType::END_OF_INPUT; }

  void AddToken(std::string_view text, idx_t offset, TokenType type,
                TokenClass token_class);
  void AddWord(std::string_view text, idx_t offset);
  void AddOperator(std::string_view text, idx_t offset);

 public:
  std::string_view sql;
  std::vector<MatcherToken>& tokens;
  optional_ptr<const GrammarLiteralTable> literals;
};

class Tokenizer {
 public:
  explicit Tokenizer(const PEGKeywordHelper& keyword_helper);

 public:
  //! Tokenize the behavior's input and return whether autocomplete can be
  //! offered.
  bool TokenizeInput(TokenizerBehavior& behavior) const;

 protected:
  bool BackslashEscapesStringLiterals() const { return false; }
  static bool IsQuotedIdentifierDelimiter(char character) {
    return character == '"';
  }
  void PushOperatorToken(TokenizerBehavior& behavior, idx_t start,
                         idx_t end) const;

 private:
  //! Core tokenization loop. Returns true on a clean exit, false if the input
  //! ended inside an unterminated comment / dollar-quoted string. Does NOT
  //! append the trailing sentinel -- `TokenizeInput()` is the one that appends
  //! `GetTerminator()` (clean) or `END_OF_INPUT` (dirty) based on the return
  //! value.
  bool TokenizeInputInternal(TokenizerBehavior& behavior) const;
  bool IsCompoundColonToken(std::string_view sql, idx_t pos,
                            idx_t& token_length) const;
  static bool IsHashOperatorToken(std::string_view sql, idx_t pos,
                                  idx_t& token_length);
  static const std::array<StandardByteClass, 256>& StandardByteClasses();
  static bool IsExponent(std::string_view sql, idx_t pos);

 public:
  static idx_t SkipWhitespace(std::string_view sql, idx_t pos);
  static bool IsSingleByteOperator(char c) {
    switch (c) {
      case '(':
      case ')':
      case '{':
      case '}':
      case '[':
      case ']':
      case ',':
      case ':':
      case '?':
      case '$':
      case '#':
        return true;
      default:
        return false;
    }
  }
  static bool CharacterIsInitialNumber(char c) {
    if (c >= '0' && c <= '9') {
      return true;
    }
    return c == '.';
  }
  static bool CharacterIsScientific(char c) {
    switch (c) {
      case 'e':
      case 'E':
        return true;
      default:
        return false;
    }
  }
  static bool CharacterIsIntegerPrefix(char c) {
    switch (c) {
      case 'x':
      case 'X':
      case 'o':
      case 'O':
      case 'b':
      case 'B':
        return true;
      default:
        return false;
    }
  }
  static bool CharacterIsIdentifierPart(char c) {
    return absl::ascii_isalnum(c) || c == '_' || c == '$' ||
           static_cast<uint8_t>(c) >= 0x80;
  }
  static idx_t PrefixedIntegerLength(std::string_view text);
  static bool CharacterIsControlFlow(char c) {
    switch (c) {
      case '\'':
      case ';':
      case '"':
      case '.':
        return true;
      default:
        return false;
    }
  }
  static bool CharacterIsKeyword(char c) {
    if (IsSingleByteOperator(c)) {
      return false;
    }
    if (StringUtil::CharacterIsOperator(c)) {
      return false;
    }
    if (absl::ascii_isspace(c)) {
      return false;
    }
    if (CharacterIsControlFlow(c)) {
      return false;
    }
    return true;
  }
  static bool CharacterIsOperator(char c) {
    switch (c) {
      case '+':
      case '-':
      case '*':
      case '/':
      case '%':
      case '^':
      case '<':
      case '>':
      case '=':
      case '~':
      case '!':
      case '@':
      case '&':
      case '|':
        return true;
      default:
        return false;
    }
  }
  static bool CharacterIsSpecialStringCharacter(char c) {
    if (c == 'N' || c == 'n') {
      return true;
    }
    if (c == 'X' || c == 'x') {
      return true;
    }
    if (c == 'E' || c == 'e') {
      return true;
    }
    if (c == 'B' || c == 'b') {
      return true;
    }
    if (c == 'U' || c == 'u') {
      return true;
    }
    return false;
  }
  static TokenType TokenizeStateToType(TokenizeState state);
  static TokenClass GetTokenClass(TokenType type, std::string_view text);

 public:
  const PEGKeywordHelper& keyword_helper;
  const GrammarLiteralTable& literal_table;
};

}  // namespace duckdb
