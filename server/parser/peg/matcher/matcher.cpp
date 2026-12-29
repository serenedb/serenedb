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

#include "server/parser/peg/matcher/matcher.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <fast_float/fast_float.h>

#include <optional>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

SuggestionType Matcher::AddSuggestion(MatchState& state) const {
  if (!state.added_suggestions->insert(*this).second) {
    return SuggestionType::MANDATORY;
  }
  return AddSuggestionInternal(state);
}

std::string Matcher::GetName() const { return rule ? rule->name : ToString(); }

Matcher& MatcherAllocator::Allocate(std::unique_ptr<Matcher> matcher) {
  auto& result = *matcher;
  result.index = NumericCast<uint32_t>(matchers.size());
  matchers.push_back(std::move(matcher));
  return result;
}

void MatcherAllocator::SetPackratMemoized(Matcher& matcher) {
  if (!matcher.packrat_slot.IsValid()) {
    matcher.packrat_slot = optional_idx(packrat_slots++);
  }
}

void ParseResultAllocator::AddChunk(idx_t size) {
  const auto capacity = std::max(
    {size, FIRST_CHUNK_SIZE, std::min(2 * chunk.GetSize(), MAX_CHUNK_GROWTH)});
  if (chunk.IsSet()) {
    full_chunks.push_back(std::move(chunk));
  }
  chunk = memory.Allocate(capacity);
  next = chunk.get();
  chunk_end = next + capacity;
}

std::string_view ParseResultAllocator::Lower(std::string_view text) {
  if (StringUtil::IsLower(text)) {
    return text;
  }
  auto data = AllocateText(text.size());
  absl::c_transform(text, data, absl::ascii_tolower);
  return std::string_view(data, text.size());
}

idx_t ParseResultAllocator::CopyUnquoted(std::string_view body, char quote,
                                         char* target) {
  idx_t size = 0;
  for (idx_t i = 0; i < body.size(); i++) {
    target[size++] = body[i];
    if (body[i] == quote && i + 1 < body.size() && body[i + 1] == quote) {
      i++;
    }
  }
  return size;
}

std::string_view ParseResultAllocator::Unquote(std::string_view body,
                                               char quote) {
  if (body.find(quote) == std::string_view::npos) {
    return body;
  }
  auto data = AllocateText(body.size());
  return FinishText(data, CopyUnquoted(body, quote, data));
}

struct UnicodeEscapeForms {
  int error;
  std::string_view text;

  [[noreturn]] void ThrowInvalid() const {
    THROW_SQL_ERROR(ERR_CODE(error), ERR_MSG("invalid Unicode escape"),
                    ERR_HINT("Unicode escapes must be ", text, "."));
  }
};

static constexpr UnicodeEscapeForms ESCAPE_STRING_FORMS{
  ERRCODE_INVALID_ESCAPE_SEQUENCE, "\\uXXXX or \\UXXXXXXXX"};
static constexpr UnicodeEscapeForms UNICODE_STRING_FORMS{ERRCODE_SYNTAX_ERROR,
                                                         "\\XXXX or \\+XXXXXX"};

static uint32_t ReadHexDigits(std::string_view text, idx_t& pos, idx_t digits,
                              const UnicodeEscapeForms& forms) {
  if (pos + digits >= text.size()) {
    forms.ThrowInvalid();
  }
  uint32_t code_point = 0;
  for (idx_t k = 1; k <= digits; k++) {
    if (!absl::ascii_isxdigit(text[pos + k])) {
      forms.ThrowInvalid();
    }
    code_point = (code_point << 4) | StringUtil::GetHexValue(text[pos + k]);
  }
  pos += digits;
  return code_point;
}

template<typename NEXT>
static idx_t CopyCodePoint(uint32_t code_point, NEXT&& next, char* target) {
  if (code_point >= 0xD800 && code_point <= 0xDBFF) {
    const std::optional<uint32_t> low = next();
    if (!low || *low < 0xDC00 || *low > 0xDFFF) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("invalid Unicode surrogate pair"));
    }
    code_point = 0x10000 + ((code_point - 0xD800) << 10) + (*low - 0xDC00);
  } else if (code_point >= 0xDC00 && code_point <= 0xDFFF) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("invalid Unicode surrogate pair"));
  }
  if (code_point == 0 || code_point > 0x10FFFF) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("invalid Unicode escape value"));
  }
  int size = 0;
  irs::utf8_utils::CodepointToUtf8(static_cast<int>(code_point), size, target);
  return static_cast<idx_t>(size);
}

static idx_t CopyUnicodeEscape(std::string_view text, idx_t& pos,
                               char* target) {
  const auto read = [&] {
    return ReadHexDigits(text, pos, text[pos] == 'u' ? 4 : 8,
                         ESCAPE_STRING_FORMS);
  };
  const auto next = [&]() -> std::optional<uint32_t> {
    if (pos + 2 >= text.size() || text[pos + 1] != '\\' ||
        (text[pos + 2] != 'u' && text[pos + 2] != 'U')) {
      return std::nullopt;
    }
    pos += 2;
    return read();
  };
  return CopyCodePoint(read(), next, target);
}

static char UnicodeEscapeCharacter(std::string_view clause) {
  if (clause.empty()) {
    return '\\';
  }
  const char escape = clause[clause.size() - 2];
  if (absl::ascii_isxdigit(escape) || absl::ascii_isspace(escape) ||
      escape == '+' || escape == '\'' || escape == '"' ||
      !absl::ascii_isascii(escape)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("invalid Unicode escape character at or near \"'",
                            std::string_view(&escape, 1), "'\""));
  }
  return escape;
}

idx_t ParseResultAllocator::CopyUnicode(std::string_view token,
                                        idx_t prefix_length, char* target) {
  const char quote = token[prefix_length - 1];
  idx_t end = token.find(quote, prefix_length);
  while (end + 1 < token.size() && token[end + 1] == quote) {
    end = token.find(quote, end + 2);
  }
  const auto text = token.substr(prefix_length, end - prefix_length);
  const char escape = UnicodeEscapeCharacter(token.substr(end + 1));
  idx_t size = 0;
  for (idx_t pos = 0; pos < text.size(); pos++) {
    if (text[pos] != escape) {
      target[size++] = text[pos];
      pos += text[pos] == quote;
      continue;
    }
    if (pos + 1 < text.size() && text[pos + 1] == escape) {
      target[size++] = escape;
      pos++;
      continue;
    }
    const auto read = [&] {
      const bool six = pos + 1 < text.size() && text[pos + 1] == '+';
      pos += six;
      return ReadHexDigits(text, pos, six ? 6 : 4, UNICODE_STRING_FORMS);
    };
    const auto next = [&]() -> std::optional<uint32_t> {
      if (pos + 2 >= text.size() || text[pos + 1] != escape ||
          text[pos + 2] == escape) {
        return std::nullopt;
      }
      pos++;
      return read();
    };
    size += CopyCodePoint(read(), next, target + size);
  }
  return size;
}

std::string_view ParseResultAllocator::UnquoteUnicode(std::string_view token) {
  auto data = AllocateText(token.size());
  return FinishText(data, CopyUnicode(token, 3, data));
}

idx_t ParseResultAllocator::CopyUnescaped(std::string_view body, char* target) {
  idx_t size = 0;
  for (idx_t i = 0; i < body.size(); i++) {
    if (body[i] != '\\') {
      target[size++] = body[i];
      i += body[i] == '\'';
      continue;
    }
    i++;
    switch (body[i]) {
      case 'b':
        target[size++] = '\b';
        break;
      case 'f':
        target[size++] = '\f';
        break;
      case 'n':
        target[size++] = '\n';
        break;
      case 'r':
        target[size++] = '\r';
        break;
      case 't':
        target[size++] = '\t';
        break;
      case 'v':
        target[size++] = '\v';
        break;
      case '0':
      case '1':
      case '2':
      case '3':
      case '4':
      case '5':
      case '6':
      case '7': {
        idx_t oct_end = i + 1;
        while (oct_end < body.size() && oct_end - i < 3 &&
               body[oct_end] >= '0' && body[oct_end] <= '7') {
          oct_end++;
        }
        uint32_t code_unit = 0;
        [[maybe_unused]] const auto parsed = fast_float::from_chars(
          body.data() + i, body.data() + oct_end, code_unit, 8);
        D_ASSERT(parsed.ec == std::errc() &&
                 parsed.ptr == body.data() + oct_end);
        target[size++] = static_cast<char>(code_unit);
        i = oct_end - 1;
        break;
      }
      case 'x': {
        const idx_t hex_start = i + 1;
        idx_t hex_end = hex_start;
        while (hex_end < body.size() && hex_end - hex_start < 2 &&
               absl::ascii_isxdigit(body[hex_end])) {
          hex_end++;
        }
        if (hex_end == hex_start) {
          target[size++] = 'x';
          break;
        }
        uint32_t code_unit = 0;
        [[maybe_unused]] const auto parsed = fast_float::from_chars(
          body.data() + hex_start, body.data() + hex_end, code_unit, 16);
        D_ASSERT(parsed.ec == std::errc() &&
                 parsed.ptr == body.data() + hex_end);
        target[size++] = static_cast<char>(code_unit);
        i = hex_end - 1;
        break;
      }
      case 'u':
      case 'U':
        size += CopyUnicodeEscape(body, i, target + size);
        break;
      default:
        target[size++] = body[i];
        break;
    }
  }
  return size;
}

void ParseResultAllocator::VerifyUnescaped(std::string_view text) {
  if (text.find('\0') != std::string_view::npos) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
      ERR_MSG("Null character not permitted in escape string literal"));
  }
  irs::utf8_utils::UnicodeInvalidReason reason;
  size_t pos;
  if (irs::utf8_utils::Analyze(text.data(), text.size(), &reason, &pos) ==
      irs::utf8_utils::UnicodeType::Invalid) {
    const char* reason_str =
      reason == irs::utf8_utils::UnicodeInvalidReason::ByteMismatch
        ? "byte mismatch"
        : "invalid unicode codepoint";
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
      ERR_MSG("Invalid UTF-8 in escape string literal at byte offset ", pos,
              ": ", reason_str));
  }
}

}  // namespace duckdb
