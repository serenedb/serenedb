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

#include "server/parser/peg/tokenizer/tokenizer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/strip.h>

#include <array>

#include "iresearch/types/blob.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/marked_name.hpp"
#include "server/parser/peg/keywords/keywords.hpp"
#include "server/parser/peg/special_string_utils.hpp"

namespace duckdb {

TokenClass Tokenizer::GetTokenClass(TokenType type, std::string_view text) {
  switch (type) {
    case TokenType::IDENTIFIER:
      return TokenClass::WORD;
    case TokenType::NUMBER_LITERAL:
      return TokenClass::NUMBER;
    case TokenType::STRING_LITERAL:
      return text.front() == '\'' ? TokenClass::PLAIN_STRING
                                  : TokenClass::PREFIXED_STRING;
    case TokenType::OPERATOR:
      return absl::c_all_of(
               text, [](char c) { return c == '#' || CharacterIsOperator(c); })
               ? TokenClass::OPERATOR
               : TokenClass::OTHER;
    default:
      return TokenClass::OTHER;
  }
}

TokenizerBehavior::TokenizerBehavior(std::string_view sql,
                                     std::vector<MatcherToken>& tokens)
  : sql(sql), tokens(tokens) {}

Tokenizer::Tokenizer(const PEGKeywordHelper& keyword_helper_p)
  : keyword_helper(keyword_helper_p),
    literal_table(keyword_helper_p.GetLiteralTable()) {}

bool Tokenizer::IsCompoundColonToken(std::string_view sql, idx_t pos,
                                     idx_t& token_length) const {
  if (pos + 1 >= sql.size() || sql[pos] != ':') {
    return false;
  }
  const bool before_operator =
    pos + 2 < sql.size() && CharacterIsOperator(sql[pos + 2]);
  if (sql[pos + 1] != '=' && (sql[pos + 1] != ':' || before_operator)) {
    return false;
  }
  token_length = 2;
  return true;
}

bool Tokenizer::IsExponent(std::string_view sql, idx_t pos) {
  auto digit = pos + 1;
  if (digit < sql.size() && (sql[digit] == '+' || sql[digit] == '-')) {
    digit++;
  }
  return digit < sql.size() && absl::ascii_isdigit(sql[digit]);
}

bool Tokenizer::IsHashOperatorToken(std::string_view sql, idx_t pos,
                                    idx_t& token_length) {
  const auto rest = sql.substr(pos);
  switch (rest[0]) {
    case '<':
      if (rest.starts_with("<#>")) {
        token_length = 3;
        return true;
      }
      return false;
    case '#':
      if (rest.starts_with("#>>")) {
        token_length = 3;
        return true;
      }
      if (rest.starts_with("#>") || rest.starts_with("##")) {
        token_length = 2;
        return true;
      }
      return false;
    default:
      return false;
  }
}

TokenType Tokenizer::TokenizeStateToType(TokenizeState state) {
  switch (state) {
    case TokenizeState::STANDARD:
      return TokenType::IDENTIFIER;
    case TokenizeState::SINGLE_LINE_COMMENT:
      return TokenType::COMMENT;
    case TokenizeState::MULTI_LINE_COMMENT:
      return TokenType::COMMENT;
    case TokenizeState::QUOTED_IDENTIFIER:
      return TokenType::IDENTIFIER;
    case TokenizeState::STRING_LITERAL:
      return TokenType::STRING_LITERAL;
    case TokenizeState::KEYWORD:
      return TokenType::KEYWORD;
    case TokenizeState::NUMERIC:
      return TokenType::NUMBER_LITERAL;
    case TokenizeState::OPERATOR:
      return TokenType::OPERATOR;
    case TokenizeState::DOLLAR_QUOTED_STRING:
      return TokenType::STRING_LITERAL;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown token type"));
  }
}

void TokenizerBehavior::PushToken(idx_t start, idx_t end, TokenType type,
                                  bool unterminated) {
  if (type == TokenType::COMMENT) {
    return;
  }
  const auto text = sql.substr(start, end - start);
  AddToken(text, start, type,
           unterminated ? TokenClass::UNTERMINATED
                        : Tokenizer::GetTokenClass(type, text));
}

void TokenizerBehavior::AddToken(std::string_view text, idx_t offset,
                                 TokenType type, TokenClass token_class) {
  tokens.emplace_back(text, offset,
                      TokenSymbol::Of(literals->Lookup(text), token_class),
                      type, token_class);
}

void TokenizerBehavior::AddWord(std::string_view text, idx_t offset) {
  const auto literal = literals->Lookup(text);
  tokens.emplace_back(
    text, offset, TokenSymbol::Of(literal, TokenClass::WORD),
    literal.IsKeyword() ? TokenType::KEYWORD : TokenType::IDENTIFIER,
    TokenClass::WORD);
}

void TokenizerBehavior::AddOperator(std::string_view text, idx_t offset) {
  AddToken(text, offset, TokenType::OPERATOR,
           Tokenizer::GetTokenClass(TokenType::OPERATOR, text));
}

static bool MayStartUnicodeSpace(char c) {
  return c == '\xC2' || c == '\xE2' || c == '\xE3' || c == '\xEF';
}

static idx_t UnicodeSpaceLength(std::string_view sql, idx_t pos) {
  if (!MayStartUnicodeSpace(sql[pos])) {
    return 0;
  }
  const auto character = sql.substr(pos, 3);
  if (character.starts_with("\u00A0")) {
    return 2;
  }
  const bool is_space = (character >= "\u2000" && character <= "\u200B") ||
                        character == "\u202F" || character == "\u205F" ||
                        character == "\u2060" || character == "\u3000" ||
                        character == "\uFEFF";
  return is_space ? 3 : 0;
}

idx_t Tokenizer::SkipWhitespace(std::string_view sql, idx_t pos) {
  while (pos < sql.size()) {
    const auto length =
      absl::ascii_isspace(sql[pos]) ? 1 : UnicodeSpaceLength(sql, pos);
    if (length == 0) {
      break;
    }
    pos += length;
  }
  return pos;
}

static bool IsIdentifierPart(std::string_view sql, idx_t pos) {
  return pos < sql.size() && Tokenizer::CharacterIsIdentifierPart(sql[pos]) &&
         !UnicodeSpaceLength(sql, pos);
}

idx_t Tokenizer::PrefixedIntegerLength(std::string_view text) {
  const auto prefix = text[1] | 0x20;
  const uint32_t base = prefix == 'x' ? 16 : prefix == 'o' ? 8 : 2;
  idx_t length = 2;
  while (length < text.size()) {
    idx_t digit = length;
    if (text[digit] == '_') {
      digit++;
    }
    if (digit == text.size() || !absl::IsHexDigit(text[digit]) ||
        static_cast<uint32_t>(absl::HexDigitValue(text[digit])) >= base) {
      break;
    }
    length = digit + 1;
  }
  return length == 2 ? 0 : length;
}

bool Tokenizer::TokenizeInput(TokenizerBehavior& behavior) const {
  behavior.literals = literal_table;
  behavior.tokens.reserve(behavior.sql.size() / 4 + 32);
  const auto terminator = TokenizeInputInternal(behavior)
                            ? behavior.GetTerminator()
                            : TokenType::END_OF_INPUT;
  behavior.tokens.emplace_back(behavior.sql.size(), terminator);
  return terminator == TokenType::END_OF_INPUT_AUTOCOMPLETE;
}

void Tokenizer::PushOperatorToken(TokenizerBehavior& behavior, idx_t start,
                                  idx_t end) const {
  auto& sql = behavior.sql;
  // Apply PostgreSQL trimming rule: an operator cannot end in '+' or '-' unless
  // it contains at least one of: ~ ! @ # % ^ & | ` ?
  idx_t end_pos = end;
  bool has_special = false;
  for (idx_t pos = start; pos < end_pos; pos++) {
    char operator_char = sql[pos];
    if (operator_char == '~' || operator_char == '!' || operator_char == '@' ||
        operator_char == '#' || operator_char == '%' || operator_char == '^' ||
        operator_char == '&' || operator_char == '|' || operator_char == '`' ||
        operator_char == '?') {
      has_special = true;
      break;
    }
  }
  if (!has_special) {
    while (end_pos > start + 1 &&
           (sql[end_pos - 1] == '+' || sql[end_pos - 1] == '-')) {
      end_pos--;
    }
  }
  behavior.PushToken(start, end_pos, TokenType::OPERATOR);
  // Push any trimmed '+' or '-' characters as individual tokens
  for (idx_t pos = end_pos; pos < end; pos++) {
    behavior.AddOperator(sql.substr(pos, 1), pos);
  }
}

static const std::array<bool, 256>& WordCharacters() {
  static const auto table = [] {
    std::array<bool, 256> result{};
    for (idx_t c = 0; c < result.size(); c++) {
      // '$' is valid as a non-initial identifier character in PostgreSQL
      result[c] =
        c == '$' || (Tokenizer::CharacterIsKeyword(static_cast<char>(c)) &&
                     !MayStartUnicodeSpace(static_cast<char>(c)));
    }
    return result;
  }();
  return table;
}

const std::array<StandardByteClass, 256>& Tokenizer::StandardByteClasses() {
  static const auto table = [] {
    auto classify = [](char c) {
      if (absl::ascii_isspace(c)) {
        return StandardByteClass::SPACE;
      }
      if (MayStartUnicodeSpace(c)) {
        return StandardByteClass::UNICODE_SPACE;
      }
      if (c == '\'') {
        return StandardByteClass::STRING_QUOTE;
      }
      if (IsQuotedIdentifierDelimiter(c)) {
        return StandardByteClass::QUOTED_IDENTIFIER;
      }
      if (c == ';') {
        return StandardByteClass::SEMICOLON;
      }
      if (c == '$') {
        return StandardByteClass::DOLLAR;
      }
      if (c == '-') {
        return StandardByteClass::MINUS;
      }
      if (c == '/') {
        return StandardByteClass::SLASH;
      }
      if (c == ':') {
        return StandardByteClass::COLON;
      }
      if (c == '#' || c == '<') {
        return StandardByteClass::HASH_OPERATOR;
      }
      if (IsSingleByteOperator(c)) {
        return StandardByteClass::SINGLE_BYTE_OPERATOR;
      }
      if (CharacterIsInitialNumber(c)) {
        return StandardByteClass::NUMBER;
      }
      if (CharacterIsSpecialStringCharacter(c)) {
        return StandardByteClass::SPECIAL_STRING_PREFIX;
      }
      if (StringUtil::CharacterIsOperator(c)) {
        return StandardByteClass::OPERATOR;
      }
      return StandardByteClass::WORD;
    };
    std::array<StandardByteClass, 256> result{};
    for (idx_t c = 0; c < result.size(); c++) {
      result[c] = classify(static_cast<char>(c));
    }
    return result;
  }();
  return table;
}

static void FinishWord(TokenizerBehavior& behavior, idx_t end, idx_t& i,
                       idx_t& last_pos, TokenizeState& state) {
  if (end == behavior.sql.size()) {
    state = TokenizeState::KEYWORD;
    last_pos = i;
  } else {
    behavior.AddWord(behavior.sql.substr(i, end - i), i);
    last_pos = end;
  }
  i = end - 1;
}

static IRS_NO_INLINE void TokenizeUnicodeSpaceOrWord(
  TokenizerBehavior& behavior, const std::array<bool, 256>& word_characters,
  idx_t& i, idx_t& last_pos, TokenizeState& state) {
  auto& sql = behavior.sql;
  if (const auto length = UnicodeSpaceLength(sql, i)) {
    last_pos = i + length;
    i = last_pos - 1;
    return;
  }
  if (IsMarkedName(sql.substr(i))) {
    behavior.OnMarkedName(i);
  }
  auto end = i + 1;
  while (end < sql.size() &&
         (word_characters[static_cast<uint8_t>(sql[end])] ||
          (!absl::ascii_isascii(sql[end]) && !UnicodeSpaceLength(sql, end)))) {
    end++;
  }
  FinishWord(behavior, end, i, last_pos, state);
}

static void TokenizeWord(TokenizerBehavior& behavior,
                         const std::array<bool, 256>& word_characters, idx_t& i,
                         idx_t& last_pos, TokenizeState& state) {
  auto& sql = behavior.sql;
  auto end = i + 1;
  while (end < sql.size() && word_characters[static_cast<uint8_t>(sql[end])]) {
    end++;
  }
  if (end < sql.size() && !absl::ascii_isascii(sql[end])) [[unlikely]] {
    return TokenizeUnicodeSpaceOrWord(behavior, word_characters, i, last_pos,
                                      state);
  }
  FinishWord(behavior, end, i, last_pos, state);
}

template<typename MATCH>
static idx_t SkipToSpecial(std::string_view sql, idx_t pos,
                           const MATCH& match) {
  return std::min<idx_t>(FindSpecial(sql, pos, match), sql.size() - 1);
}

static idx_t UnicodeTokenEnd(std::string_view sql, idx_t end) {
  constexpr std::string_view keyword = "UESCAPE";
  auto rest = absl::StripLeadingAsciiWhitespace(sql.substr(end));
  if (!absl::StartsWithIgnoreCase(rest, keyword)) {
    return end;
  }
  rest = absl::StripLeadingAsciiWhitespace(rest.substr(keyword.size()));
  if (rest.size() < 3 || rest[0] != '\'' || rest[2] != '\'') {
    return end;
  }
  return NumericCast<idx_t>(rest.data() + 3 - sql.data());
}

static bool ContinuesString(const TokenizerBehavior& behavior, idx_t string_end,
                            idx_t pos) {
  if (behavior.tokens.empty()) {
    return false;
  }
  const auto previous = behavior.tokens.back().type;
  if (previous != TokenType::STRING_LITERAL && previous != TokenType::COMMENT) {
    return false;
  }
  auto& sql = behavior.sql;
  bool newline = false;
  while (string_end < pos) {
    if (absl::ascii_isspace(sql[string_end])) {
      newline |= StringUtil::CharacterIsNewline(sql[string_end]);
      string_end++;
    } else if (const auto length = UnicodeSpaceLength(sql, string_end)) {
      string_end += length;
    } else if (sql.substr(string_end).starts_with("--")) {
      string_end = FindSpecial(sql, string_end, MatchAny('\n', '\r'));
    } else {
      return false;
    }
  }
  return newline;
}

bool Tokenizer::TokenizeInputInternal(TokenizerBehavior& behavior) const {
  auto& byte_classes = StandardByteClasses();
  auto& word_characters = WordCharacters();
  auto& sql = behavior.sql;
  auto state = TokenizeState::STANDARD;
  idx_t last_pos = 0;
  bool escape_string = false;
  bool unicode_string = false;
  bool continues_string = false;
  idx_t string_end = sql.size();
  char quoted_identifier_delimiter = '"';
  std::string_view dollar_quote_marker;
  idx_t dollar_marker_start = 0;
  idx_t multi_line_comment_depth = 0;
  for (idx_t i = 0; i < sql.size(); i++) {
    auto c = sql[i];
    switch (state) {
      case TokenizeState::STANDARD:
        switch (byte_classes[static_cast<uint8_t>(c)]) {
          case StandardByteClass::SPACE:
            while (i + 1 < sql.size() &&
                   byte_classes[static_cast<uint8_t>(sql[i + 1])] ==
                     StandardByteClass::SPACE) {
              i++;
            }
            last_pos = i + 1;
            break;
          case StandardByteClass::STRING_QUOTE:
            state = TokenizeState::STRING_LITERAL;
            last_pos = i;
            continues_string = ContinuesString(behavior, string_end, i);
            escape_string &= continues_string;
            unicode_string &= continues_string;
            break;
          case StandardByteClass::QUOTED_IDENTIFIER:
            state = TokenizeState::QUOTED_IDENTIFIER;
            quoted_identifier_delimiter = c;
            last_pos = i;
            break;
          case StandardByteClass::SEMICOLON:
            // end of statement
            behavior.OnStatementEnd(i);
            last_pos = i + 1;
            break;
          case StandardByteClass::DOLLAR: {
            // Dollar-quoted string statement
            if (i + 1 >= sql.size()) {
              // We need more than a single dollar
              break;
            }
            if (sql[i + 1] >= '0' && sql[i + 1] <= '9') {
              // $[numeric] is a parameter, not a dollar-quoted string
              behavior.AddOperator(sql.substr(i, 1), i);
              break;
            }
            // Dollar-quoted string or collabel parameter ($collabel)
            last_pos = i;
            // Scan until next $
            idx_t next_dollar = 0;
            for (idx_t idx = i + 1; idx < sql.size(); idx++) {
              if (sql[idx] == '$') {
                next_dollar = idx;
                break;
              }
              if (!IsIdentifierPart(sql, idx)) {
                break;
              }
            }
            if (next_dollar == 0) {
              // Collabel parameter ($collabel)
              behavior.AddOperator(sql.substr(i, 1), i);
              break;
            }
            state = TokenizeState::DOLLAR_QUOTED_STRING;
            last_pos = i;
            i = next_dollar;
            if (i < sql.size()) {
              // Found a complete marker, store it.
              dollar_marker_start = last_pos + 1;
              dollar_quote_marker =
                sql.substr(dollar_marker_start, i - dollar_marker_start);
            }
            break;
          }
          case StandardByteClass::MINUS:
            if (i + 1 < sql.size() && sql[i + 1] == '-') {
              i++;
              state = TokenizeState::SINGLE_LINE_COMMENT;
              break;
            }
            state = TokenizeState::OPERATOR;
            last_pos = i;
            break;
          case StandardByteClass::SLASH:
            if (i + 1 < sql.size() && sql[i + 1] == '*') {
              i++;
              state = TokenizeState::MULTI_LINE_COMMENT;
              multi_line_comment_depth = 1;
              break;
            }
            state = TokenizeState::OPERATOR;
            last_pos = i;
            break;
          case StandardByteClass::COLON: {
            idx_t token_length;
            if (IsCompoundColonToken(sql, i, token_length)) {
              // Push the compound colon token
              behavior.AddOperator(sql.substr(i, token_length), last_pos);
              i += token_length - 1;
              last_pos = i + 1;
              break;
            }
            behavior.AddOperator(sql.substr(i, 1), last_pos);
            last_pos = i + 1;
            break;
          }
          case StandardByteClass::HASH_OPERATOR: {
            idx_t token_length;
            if (IsHashOperatorToken(sql, i, token_length)) {
              behavior.AddOperator(sql.substr(i, token_length), last_pos);
              i += token_length - 1;
              last_pos = i + 1;
              break;
            }
            if (c == '#') {
              behavior.AddOperator(sql.substr(i, 1), last_pos);
              last_pos = i + 1;
              break;
            }
            state = TokenizeState::OPERATOR;
            last_pos = i;
            break;
          }
          case StandardByteClass::SINGLE_BYTE_OPERATOR:
            // single-byte operator - directly push the token
            behavior.AddToken(sql.substr(i, 1), last_pos, TokenType::OPERATOR,
                              TokenClass::OTHER);
            last_pos = i + 1;
            break;
          case StandardByteClass::NUMBER:
            if (c != '.' ||
                (i + 1 < sql.size() && absl::ascii_isdigit(sql[i + 1]))) {
              // parse a numeric literal
              state = TokenizeState::NUMERIC;
              last_pos = i;
              break;
            }
            behavior.AddOperator(sql.substr(i, 1), last_pos);
            last_pos = i + 1;
            break;
          case StandardByteClass::SPECIAL_STRING_PREFIX:
            if (HasUnicodePrefix(sql.substr(i, 3))) {
              quoted_identifier_delimiter = '"';
              state = sql[i + 2] == '"' ? TokenizeState::QUOTED_IDENTIFIER
                                        : TokenizeState::STRING_LITERAL;
              last_pos = i;
              continues_string = false;
              escape_string = false;
              unicode_string = true;
              i += 2;
              break;
            }
            // Look ahead to see if a quote follows
            if (i + 1 < sql.size() && sql[i + 1] == '\'' && c != 'U' &&
                c != 'u') {
              state = TokenizeState::STRING_LITERAL;
              last_pos = i;
              continues_string = false;
              escape_string = c == 'E' || c == 'e';
              unicode_string = false;
              i++;
              break;
            }
            TokenizeWord(behavior, word_characters, i, last_pos, state);
            break;
          case StandardByteClass::OPERATOR:
            state = TokenizeState::OPERATOR;
            last_pos = i;
            break;
          case StandardByteClass::UNICODE_SPACE:
            TokenizeUnicodeSpaceOrWord(behavior, word_characters, i, last_pos,
                                       state);
            break;
          case StandardByteClass::WORD:
            TokenizeWord(behavior, word_characters, i, last_pos, state);
            break;
        }
        break;
      case TokenizeState::NUMERIC:
        if (i == last_pos + 1 && sql[last_pos] == '0' &&
            CharacterIsIntegerPrefix(c)) {
          const auto length = PrefixedIntegerLength(sql.substr(last_pos));
          i = last_pos + std::max<idx_t>(length, 2);
          if (length == 0 || IsIdentifierPart(sql, i)) {
            while (IsIdentifierPart(sql, i)) {
              i++;
            }
            behavior.OnInvalidPrefixedInteger(last_pos, i);
          }
          if (i == sql.size()) {
            i--;
            break;
          }
          behavior.PushToken(last_pos, i, TokenType::NUMBER_LITERAL);
          state = TokenizeState::STANDARD;
          last_pos = i;
          i--;
          break;
        }
        // A second '.' inside the same token, or a '.' that would be followed
        // by an identifier character (e.g. `$1.x`, `tbl.col`, `1.method()`), is
        // not part of the number. Stop here so the '.' becomes a separate
        // DotOperator token.
        if (c == '.') {
          bool already_has_dot = false;
          for (idx_t j = last_pos; j < i; j++) {
            if (sql[j] == '.') {
              already_has_dot = true;
              break;
            }
          }
          // What follows the '.' decides whether it is part of the number:
          //   digit          -> fraction,      `1.5`
          //   exponent       -> trailing dot,  `1.e5`, `4664.E+5`
          //   identifier     -> field access,  `tbl.col`, `1.method()`, `$1.x`
          //   anything else  -> trailing dot,  `42.`, `42.)`, `42.::INT`, `42.`
          //   at EOF
          bool dot_is_part_of_number;
          if (already_has_dot) {
            dot_is_part_of_number = false;
          } else if (i + 1 >= sql.size()) {
            dot_is_part_of_number = true;
          } else if (absl::ascii_isdigit(sql[i + 1])) {
            dot_is_part_of_number = true;
          } else if (CharacterIsScientific(sql[i + 1])) {
            // Only when a real exponent follows, so `1.e5` is a number while
            // `1.exp` stays a field access.
            dot_is_part_of_number = IsExponent(sql, i + 1);
          } else {
            dot_is_part_of_number =
              !absl::ascii_isalpha(sql[i + 1]) && sql[i + 1] != '_';
          }
          if (!dot_is_part_of_number) {
            behavior.PushToken(last_pos, i, TokenType::NUMBER_LITERAL);
            state = TokenizeState::STANDARD;
            last_pos = i;
            i--;
            break;
          }
          break;  // Decimal point inside a number like `1.5`.
        }
        // Check for "always allowed" numeric characters
        if (CharacterIsInitialNumber(c)) {
          break;  // Continue tokenizing
        }
        // Allow underscore only when immediately followed by a digit (no
        // consecutive underscores)
        if (c == '_' && i + 1 < sql.size() && absl::ascii_isdigit(sql[i + 1])) {
          break;
        }

        if (CharacterIsScientific(c) && IsExponent(sql, i)) {
          i++;
          break;
        }

        // --- End of number ---
        // The character 'c' is not a valid part of the number.
        behavior.PushToken(last_pos, i, TokenType::NUMBER_LITERAL);
        state = TokenizeState::STANDARD;
        last_pos = i;
        i--;
        break;
      case TokenizeState::OPERATOR:
        if (c == '-' && i + 1 < sql.size() && sql[i + 1] == '-') {
          PushOperatorToken(behavior, last_pos, i);
          state = TokenizeState::STANDARD;
          last_pos = i;
          i--;
          break;
        }
        if (c == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
          PushOperatorToken(behavior, last_pos, i);
          // Go back to STANDARD state so it tokenizes as a block comment
          state = TokenizeState::STANDARD;
          last_pos = i;
          i--;
          break;
        }
        // operator literal - check if this is still an operator
        if (!CharacterIsOperator(c)) {
          PushOperatorToken(behavior, last_pos, i);
          state = TokenizeState::STANDARD;
          last_pos = i;
          i--;
        }
        break;
      case TokenizeState::STRING_LITERAL:
        i = SkipToSpecial(sql, i, MatchAny('\'', '\\'));
        c = sql[i];
        if ((escape_string || BackslashEscapesStringLiterals()) && c == '\\' &&
            i + 1 < sql.size()) {
          i++;
          break;
        }
        if (c == '\'') {
          if (i + 1 < sql.size() && sql[i + 1] == '\'') {
            // escaped - skip escape
            i++;
          } else {
            const auto quote = i;
            if (unicode_string) {
              i = UnicodeTokenEnd(sql, i + 1) - 1;
            }
            behavior.PushToken(last_pos, i + 1, TokenType::STRING_LITERAL);
            behavior.tokens.back().continues_string = continues_string;
            last_pos = i + 1;
            string_end = i == quote ? last_pos : sql.size();
            state = TokenizeState::STANDARD;
          }
        }
        break;
      case TokenizeState::QUOTED_IDENTIFIER:
        i = SkipToSpecial(sql, i, MatchAny(quoted_identifier_delimiter));
        c = sql[i];
        if (c == quoted_identifier_delimiter) {
          if (i + 1 < sql.size() && sql[i + 1] == quoted_identifier_delimiter) {
            // escaped - skip escape
            i++;
          } else {
            if (HasUnicodePrefix(sql.substr(last_pos))) {
              i = UnicodeTokenEnd(sql, i + 1) - 1;
            }
            behavior.PushToken(last_pos, i + 1, TokenType::IDENTIFIER);
            last_pos = i + 1;
            state = TokenizeState::STANDARD;
          }
        }
        break;
      case TokenizeState::SINGLE_LINE_COMMENT:
        i = SkipToSpecial(sql, i, MatchAny('\n', '\r'));
        c = sql[i];
        if (c == '\n' || c == '\r') {
          behavior.PushToken(last_pos, i + 1, TokenType::COMMENT);
          last_pos = i + 1;
          state = TokenizeState::STANDARD;
        }
        break;
      case TokenizeState::MULTI_LINE_COMMENT:
        i = SkipToSpecial(sql, i, MatchAny('/', '*'));
        c = sql[i];
        if (c == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
          i++;
          multi_line_comment_depth++;
        } else if (c == '*' && i + 1 < sql.size() && sql[i + 1] == '/') {
          i++;
          multi_line_comment_depth--;
          if (multi_line_comment_depth == 0) {
            behavior.PushToken(last_pos, i + 1, TokenType::COMMENT);
            last_pos = i + 1;
            state = TokenizeState::STANDARD;
          }
        }
        break;
      case TokenizeState::DOLLAR_QUOTED_STRING: {
        i = SkipToSpecial(sql, i, MatchAny('$'));
        c = sql[i];
        // Dollar-quoted string -- all that will get us out is a $[marker]$
        if (c != '$') {
          break;
        }
        if (i + 1 >= sql.size()) {
          // No room for the final dollar
          break;
        }
        // Skip to the next dollar symbol
        idx_t start = i + 1;
        idx_t end = start;
        while (end < sql.size() && sql[end] != '$') {
          end++;
        }
        if (end >= sql.size()) {
          // No final dollar, continue as normal
          break;
        }
        if (end - start != dollar_quote_marker.size()) {
          // Length mismatch, cannot match
          break;
        }
        if (sql.compare(start, dollar_quote_marker.size(),
                        dollar_quote_marker) != 0) {
          // marker mismatch
          break;
        }
        // Marker found! Revert to standard state
        behavior.PushToken(last_pos, end + 1, TokenType::STRING_LITERAL);
        dollar_quote_marker = {};
        state = TokenizeState::STANDARD;
        i = end;
        last_pos = i + 1;
        break;
      }
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("unrecognized tokenize state"));
    }
  }

  switch (state) {
    case TokenizeState::SINGLE_LINE_COMMENT:
      behavior.PushToken(last_pos, sql.size(), TokenType::COMMENT);
      return false;
    case TokenizeState::MULTI_LINE_COMMENT:
      behavior.PushToken(last_pos, sql.size(), TokenType::COMMENT, true);
      return false;
    case TokenizeState::OPERATOR:
      PushOperatorToken(behavior, last_pos, sql.size());
      return true;
    case TokenizeState::DOLLAR_QUOTED_STRING:
      behavior.PushToken(last_pos, sql.size(), TokenType::STRING_LITERAL, true);
      return false;
    default:
      break;
  }
  behavior.OnLastToken(state, sql.substr(last_pos), last_pos);
  return true;
}

void TokenizerBehavior::OnStatementEnd(idx_t pos) {
  // Default: Do nothing
}

void TokenizerBehavior::OnInvalidPrefixedInteger(idx_t start, idx_t end) {}

void TokenizerBehavior::OnMarkedName(idx_t start) {}

void TokenizerBehavior::OnLastToken(TokenizeState state,
                                    std::string_view last_word,
                                    idx_t last_pos) {
  if (last_word.empty()) {
    return;
  }
  if (state == TokenizeState::KEYWORD) {
    AddWord(last_word, last_pos);
    return;
  }
  const auto type = Tokenizer::TokenizeStateToType(state);
  AddToken(last_word, last_pos, type,
           type == TokenType::NUMBER_LITERAL ? TokenClass::NUMBER
                                             : TokenClass::UNTERMINATED);
}

}  // namespace duckdb
