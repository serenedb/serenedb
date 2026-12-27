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

#include "iresearch/parser/peg/matcher.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <fast_float/fast_float.h>

#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/utf8_utils.hpp"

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

static uint32_t ReadUnicodeEscape(std::string_view text, idx_t& pos) {
  const idx_t digits = text[pos] == 'u' ? 4 : 8;
  if (pos + digits >= text.size()) {
    throw ParserException("invalid Unicode escape");
  }
  uint32_t code_point = 0;
  for (idx_t k = 1; k <= digits; k++) {
    if (!absl::ascii_isxdigit(text[pos + k])) {
      throw ParserException("invalid Unicode escape");
    }
    code_point = (code_point << 4) | StringUtil::GetHexValue(text[pos + k]);
  }
  pos += digits;
  return code_point;
}

static idx_t CopyUnicodeEscape(std::string_view text, idx_t& pos,
                               char* target) {
  auto code_point = ReadUnicodeEscape(text, pos);
  if (code_point >= 0xD800 && code_point <= 0xDBFF) {
    if (pos + 2 >= text.size() || text[pos + 1] != '\\' ||
        (text[pos + 2] != 'u' && text[pos + 2] != 'U')) {
      throw ParserException("invalid Unicode surrogate pair");
    }
    pos += 2;
    const auto low = ReadUnicodeEscape(text, pos);
    if (low < 0xDC00 || low > 0xDFFF) {
      throw ParserException("invalid Unicode surrogate pair");
    }
    code_point = 0x10000 + ((code_point - 0xD800) << 10) + (low - 0xDC00);
  } else if (code_point >= 0xDC00 && code_point <= 0xDFFF) {
    throw ParserException("invalid Unicode surrogate pair");
  }
  if (code_point == 0 || code_point > 0x10FFFF) {
    throw ParserException("invalid Unicode escape value");
  }
  int size = 0;
  irs::utf8_utils::CodepointToUtf8(static_cast<int>(code_point), size, target);
  return static_cast<idx_t>(size);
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
    throw ParserException(
      "Null character not permitted in escape string literal");
  }
  irs::utf8_utils::UnicodeInvalidReason reason;
  size_t pos;
  if (irs::utf8_utils::Analyze(text.data(), text.size(), &reason, &pos) ==
      irs::utf8_utils::UnicodeType::Invalid) {
    const char* reason_str =
      reason == irs::utf8_utils::UnicodeInvalidReason::ByteMismatch
        ? "byte mismatch"
        : "invalid unicode codepoint";
    throw ParserException(
      "Invalid UTF-8 in escape string literal at byte offset %d: %s", pos,
      reason_str);
  }
}

}  // namespace duckdb
