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

#include <absl/strings/ascii.h>

#include <string_view>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

inline idx_t SkipArrayQuoted(std::string_view text, idx_t pos) {
  const char quote = text[pos];
  const auto match = MatchAny(quote, '\\');
  for (pos++;;) {
    pos = FindSpecial(text, pos, match);
    if (pos >= text.size()) {
      return DConstants::INVALID_INDEX;
    }
    if (text[pos] == quote) {
      return pos + 1;
    }
    if (pos + 1 >= text.size()) {
      return DConstants::INVALID_INDEX;
    }
    pos += 2;
  }
}

struct DuckDBListGrammar {
  static constexpr idx_t MAX_DEPTH = 256;

  static char Closer(char c) {
    return c == '[' ? ']' : c == '{' ? '}' : c == '(' ? ')' : '\0';
  }

  //! Returns the position after the group that starts at `pos`, or
  //! INVALID_INDEX when it is unterminated. `opens` says whether a quote right
  //! after a backslash starts a quoted run.
  template<typename OPENS>
  static idx_t SkipGroup(std::string_view text, idx_t pos, OPENS&& opens) {
    char inline_closers[MAX_DEPTH];
    std::string spilled;
    char* closers = inline_closers;
    idx_t depth = 0;
    idx_t escape_at = DConstants::INVALID_INDEX;
    const auto match = MatchAny('"', '\'', '[', '{', '(', ']', '}', ')', '\\');
    while (true) {
      pos = FindSpecial(text, pos, match);
      if (pos >= text.size()) {
        return DConstants::INVALID_INDEX;
      }
      const char c = text[pos];
      if (c == '"' || c == '\'') {
        if (escape_at == pos && !opens()) {
          pos++;
          continue;
        }
        pos = SkipArrayQuoted(text, pos);
        if (pos == DConstants::INVALID_INDEX) {
          return pos;
        }
        continue;
      }
      if (const char closer = Closer(c)) {
        if (depth == MAX_DEPTH && closers == inline_closers) {
          spilled.assign(inline_closers, MAX_DEPTH);
        }
        if (depth >= MAX_DEPTH) {
          spilled.push_back(closer);
          closers = spilled.data();
        } else {
          closers[depth] = closer;
        }
        depth++;
      } else if (c == '\\') {
        escape_at = pos + 1;
      } else if (c == closers[depth - 1]) {
        if (--depth == 0) {
          return pos + 1;
        }
        if (depth >= MAX_DEPTH) {
          spilled.pop_back();
          closers = spilled.data();
        }
      }
      pos++;
    }
  }
};

inline idx_t SkipArraySpace(std::string_view text, idx_t pos) {
  while (pos < text.size() && absl::ascii_isspace(text[pos])) {
    pos++;
  }
  return pos;
}

//! Scans a DuckDB element from `pos` to the first top-level `stop_a` or
//! `stop_b` and returns its position, or INVALID_INDEX when the text ends first
//! or a quote or group is unterminated. A backslash makes the next byte no
//! quote; `escape_at` holds the position it applies to. `element` is what comes
//! before the stop, trimmed; a `plain` one has no quotes or backslashes to
//! remove.
inline auto DuckDBElementMatch(char stop_a, char stop_b) {
  return MatchAny(stop_a, stop_b, '"', '\'', '[', '{', '(', '\\');
}

inline bool DuckDBElementByte(char c, char stop_a, char stop_b) {
  return c == stop_a || c == stop_b || c == '"' || c == '\'' || c == '[' ||
         c == '{' || c == '(' || c == '\\';
}

template<typename MATCH>
idx_t ScanDuckDBElement(std::string_view text, idx_t pos, const MATCH& match,
                        char stop_a, char stop_b, idx_t& escape_at,
                        std::string_view& element, bool& plain) {
  constexpr idx_t SCALAR_BYTES = 16;
  pos = SkipArraySpace(text, pos);
  const idx_t begin = pos;
  plain = true;
  while (true) {
    const idx_t scalar_end = std::min<idx_t>(text.size(), pos + SCALAR_BYTES);
    while (pos < scalar_end && !DuckDBElementByte(text[pos], stop_a, stop_b)) {
      pos++;
    }
    if (pos == scalar_end) {
      pos = FindSpecial(text, pos, match);
    }
    if (pos >= text.size()) {
      return DConstants::INVALID_INDEX;
    }
    const char c = text[pos];
    if (c == stop_a || c == stop_b) {
      idx_t end = pos;
      while (end > begin && absl::ascii_isspace(text[end - 1])) {
        end--;
      }
      element = text.substr(begin, end - begin);
      return pos;
    }
    if (c == '"' || c == '\'') {
      plain = false;
      if (escape_at == pos) {
        pos++;
        continue;
      }
      pos = SkipArrayQuoted(text, pos);
    } else if (c == '\\') {
      plain = false;
      escape_at = ++pos;
      continue;
    } else {
      pos = DuckDBListGrammar::SkipGroup(text, pos, [&] {
        plain = false;
        return false;
      });
    }
    if (pos == DConstants::INVALID_INDEX) {
      return pos;
    }
  }
}

//! A backslash right before a separator escapes the byte right after it, unless
//! that byte is a blank.
inline idx_t CarryDuckDBEscape(std::string_view text, idx_t stop,
                               idx_t escape_at) {
  return escape_at == stop && stop + 1 < text.size() &&
             !absl::ascii_isspace(text[stop + 1])
           ? stop + 1
           : DConstants::INVALID_INDEX;
}

//! Scans a DuckDB struct key from `pos` to the first `stop`; the key is [begin,
//! end), empty when begin is INVALID_INDEX. An escaped byte belongs to the key,
//! a quoted run is skipped, groups are not special.
inline idx_t ScanDuckDBKey(std::string_view text, idx_t pos, char stop,
                           idx_t& escape_at, idx_t& begin, idx_t& end) {
  begin = DConstants::INVALID_INDEX;
  const auto take = [&](idx_t at) {
    if (begin == DConstants::INVALID_INDEX) {
      begin = at;
    }
    end = at + 1;
  };
  while (pos < text.size()) {
    const char c = text[pos];
    if (c == stop) {
      return pos;
    }
    if (escape_at == pos) {
      take(pos);
    } else if (c == '"' || c == '\'') {
      take(pos);
      pos = SkipArrayQuoted(text, pos);
      if (pos == DConstants::INVALID_INDEX) {
        return pos;
      }
      take(pos - 1);
      continue;
    } else if (c == '\\') {
      take(pos);
      escape_at = pos + 1;
    } else if (!absl::ascii_isspace(c)) {
      take(pos);
    }
    pos++;
  }
  return DConstants::INVALID_INDEX;
}

//! Splits DuckDB list text, `[a, b]` or `{a, b}` with surrounding whitespace.
//! Each element is handed to `emit` with its surrounding whitespace trimmed and
//! its quotes kept, and whether it is plain; an empty slot is an empty view.
template<typename EMIT, typename CHECK>
bool SplitDuckDBList(std::string_view text, char custom_delimiter, EMIT&& emit,
                     CHECK&& check) {
  constexpr idx_t CHECK_BYTES = idx_t(1) << 20;
  idx_t pos = SkipArraySpace(text, 0);
  if (pos == text.size() || (text[pos] != '[' && text[pos] != '{')) {
    return false;
  }
  const char close = text[pos] == '[' ? ']' : '}';
  const char delimiter = text[pos] == '[' ? ',' : custom_delimiter;
  pos++;
  const auto match = DuckDBElementMatch(delimiter, close);
  bool seen = false;
  idx_t checked = pos;
  idx_t escape_at = DConstants::INVALID_INDEX;
  while (true) {
    std::string_view element;
    bool plain;
    pos = ScanDuckDBElement(text, pos, match, delimiter, close, escape_at,
                            element, plain);
    if (pos == DConstants::INVALID_INDEX) {
      return false;
    }
    if (text[pos] != close || !element.empty() || seen) {
      emit(element, plain);
      seen = true;
    }
    if (text[pos] == close) {
      break;
    }
    if (pos - checked >= CHECK_BYTES) {
      check();
      checked = pos;
    }
    escape_at = CarryDuckDBEscape(text, pos, escape_at);
    pos++;
  }
  return SkipArraySpace(text, pos + 1) == text.size();
}

//! Splits DuckDB map text, `{k=v, ...}`. `key` and `value` get each side
//! trimmed (empty when blank) and whether it is plain, and return false to
//! reject the text.
template<typename KEY, typename VALUE, typename CHECK>
bool SplitDuckDBMap(std::string_view text, KEY&& key, VALUE&& value,
                    CHECK&& check) {
  constexpr idx_t CHECK_BYTES = idx_t(1) << 20;
  idx_t pos = SkipArraySpace(text, 0);
  if (pos == text.size() || text[pos] != '{') {
    return false;
  }
  pos = SkipArraySpace(text, pos + 1);
  if (pos == text.size()) {
    return false;
  }
  if (text[pos] == '}') {
    return SkipArraySpace(text, pos + 1) == text.size();
  }
  idx_t checked = pos;
  idx_t escape_at = DConstants::INVALID_INDEX;
  const auto key_match = DuckDBElementMatch('=', '=');
  const auto value_match = DuckDBElementMatch(',', '}');
  while (true) {
    std::string_view element;
    bool plain;
    pos = ScanDuckDBElement(text, pos, key_match, '=', '=', escape_at, element,
                            plain);
    if (pos == DConstants::INVALID_INDEX || !key(element, plain)) {
      return false;
    }
    escape_at = CarryDuckDBEscape(text, pos, escape_at);
    pos = ScanDuckDBElement(text, pos + 1, value_match, ',', '}', escape_at,
                            element, plain);
    if (pos == DConstants::INVALID_INDEX) {
      return false;
    }
    value(element, plain);
    if (text[pos] == '}') {
      break;
    }
    if (pos - checked >= CHECK_BYTES) {
      check();
      checked = pos;
    }
    escape_at = CarryDuckDBEscape(text, pos, escape_at);
    pos++;
  }
  return SkipArraySpace(text, pos + 1) == text.size();
}

//! Splits DuckDB struct text: `{name: value, ...}` hands `key` each name (an
//! empty name rejects the text) and `value` its value; `(value, ...)` hands
//! `value` each value with an empty name, and allows a trailing comma. Values
//! are trimmed, empty when blank, and come with whether they are plain; a
//! callback returns false to reject the text.
//! `key` also gets the text from the name's first byte through its colon, empty
//! when an escape reaches over either end. Where such a text comes again,
//! `known` may return its size instead of having the name scanned.
template<typename KNOWN, typename KEY, typename VALUE>
bool SplitDuckDBStruct(std::string_view text, KNOWN&& known, KEY&& key,
                       VALUE&& value) {
  idx_t pos = SkipArraySpace(text, 0);
  if (pos == text.size() || (text[pos] != '{' && text[pos] != '(')) {
    return false;
  }
  const char close = text[pos] == '{' ? '}' : ')';
  pos = SkipArraySpace(text, pos + 1);
  if (pos == text.size()) {
    return false;
  }
  if (text[pos] == close) {
    return SkipArraySpace(text, pos + 1) == text.size();
  }
  idx_t escape_at = DConstants::INVALID_INDEX;
  const auto match = DuckDBElementMatch(',', close);
  while (true) {
    if (close == '}') {
      const bool escaped = escape_at != DConstants::INVALID_INDEX;
      if (const idx_t size = escaped ? 0 : known(text.substr(pos))) {
        pos += size;
      } else {
        const idx_t first = pos;
        idx_t begin;
        idx_t end;
        pos = ScanDuckDBKey(text, pos, ':', escape_at, begin, end);
        if (pos == DConstants::INVALID_INDEX ||
            begin == DConstants::INVALID_INDEX ||
            !key(text.substr(begin, end - begin),
                 escaped || escape_at == pos
                   ? std::string_view()
                   : text.substr(first, pos + 1 - first))) {
          return false;
        }
        escape_at = CarryDuckDBEscape(text, pos, escape_at);
        pos++;
      }
    }
    std::string_view element;
    bool plain;
    pos = ScanDuckDBElement(text, pos, match, ',', close, escape_at, element,
                            plain);
    if (pos == DConstants::INVALID_INDEX || !value(element, plain)) {
      return false;
    }
    if (text[pos] == close) {
      break;
    }
    escape_at = CarryDuckDBEscape(text, pos, escape_at);
    pos = SkipArraySpace(text, pos + 1);
    if (close == ')' && pos < text.size() && text[pos] == ')') {
      break;
    }
  }
  return SkipArraySpace(text, pos + 1) == text.size();
}

struct PostgresArrayGrammar {
  static idx_t SkipGroup(std::string_view text, idx_t pos) {
    idx_t depth = 0;
    const auto match = MatchAny('"', '{', '}', '\\');
    while (true) {
      pos = FindSpecial(text, pos, match);
      if (pos >= text.size()) {
        return DConstants::INVALID_INDEX;
      }
      const char c = text[pos];
      if (c == '\\') {
        pos += 2;
        continue;
      }
      if (c == '"') {
        pos = SkipArrayQuoted(text, pos);
        if (pos == DConstants::INVALID_INDEX) {
          return pos;
        }
        continue;
      }
      if (c == '{') {
        depth++;
      } else if (--depth == 0) {
        return pos + 1;
      }
      pos++;
    }
  }
};

//! Splits the body of a PostgreSQL array, the text inside its braces. Each
//! element is a nested
//! `{...}` group (emitted with group = true), a quoted string or a plain run;
//! it is handed to `emit` trimmed, with its quotes and escapes kept; false from
//! `emit` ends the split. Empty or blank text has no elements.
template<typename EMIT>
bool SplitPostgresArray(std::string_view body, char delimiter, EMIT&& emit) {
  const idx_t size = body.size();
  idx_t pos = SkipArraySpace(body, 0);
  if (pos == size) {
    return true;
  }
  const auto plain = MatchAny(delimiter, '\\');
  while (true) {
    pos = SkipArraySpace(body, pos);
    const idx_t begin = pos;
    idx_t escaped_end = begin;
    bool group = false;
    if (pos < size && body[pos] == '{') {
      group = true;
      pos = PostgresArrayGrammar::SkipGroup(body, pos);
    } else if (pos < size && body[pos] == '"') {
      pos = SkipArrayQuoted(body, pos);
    } else {
      while (true) {
        pos = FindSpecial(body, pos, plain);
        if (pos >= size || body[pos] == delimiter) {
          break;
        }
        pos = std::min(pos + 2, size);
        escaped_end = pos;
      }
    }
    if (pos == DConstants::INVALID_INDEX) {
      return false;
    }
    const auto blank = absl::StripTrailingAsciiWhitespace(
      body.substr(escaped_end, pos - escaped_end));
    if (!emit(body.substr(begin, escaped_end + blank.size() - begin), group)) {
      return false;
    }
    pos = SkipArraySpace(body, pos);
    if (pos >= size) {
      return true;
    }
    if (body[pos] != delimiter) {
      return false;
    }
    pos++;
  }
}

}  // namespace duckdb
