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

#include "iresearch/utils/string/glob.hpp"

#include <absl/strings/ascii.h>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"

namespace duckdb {
namespace {

IRS_NO_INLINE bool GlobMultiByteCharacter(const char* data, idx_t size,
                                          idx_t& pos, uint32_t& character) {
  const auto* bytes = reinterpret_cast<const irs::byte_type*>(data);
  size_t end = pos;
  while (end > 0 && pos - end < 3 &&
         irs::utf8_utils::IsContinuation(data[end])) {
    end--;
  }
  if (end < pos) {
    irs::utf8_utils::DecodeReplacing(bytes, size, end);
    if (end > pos) {
      return false;
    }
  }
  end = pos;
  character = irs::utf8_utils::DecodeReplacing(bytes, size, end);
  pos = end;
  return true;
}

IRS_FORCE_INLINE bool GlobCharacter(const char* data, idx_t size, idx_t& pos,
                                    uint32_t& character) {
  if (absl::ascii_isascii(static_cast<uint8_t>(data[pos]))) [[likely]] {
    character = static_cast<uint8_t>(data[pos++]);
    return true;
  }
  auto end = pos;
  const bool starts_here = GlobMultiByteCharacter(data, size, end, character);
  pos = end;
  return starts_here;
}

bool GlobMatchesBracket(uint32_t s, const char* pattern, idx_t plen,
                        idx_t& pidx, bool& valid_pattern) {
  idx_t pos = pidx;
  valid_pattern = false;
  if (pos == plen) {
    return false;
  }
  // check the first character
  // if it is an exclamation mark we need to invert our logic
  const bool invert = pattern[pos] == '!';
  pos += invert;
  bool found_match = false;
  const idx_t start_pos = pos;
  // now check the remainder of the pattern
  while (pos < plen) {
    // if the first character is a closing bracket, we match it literally
    // otherwise it indicates an end of bracket
    if (pattern[pos] == ']' && pos > start_pos) {
      // end of bracket found: we are done
      pidx = pos + 1;
      valid_pattern = true;
      return found_match != invert;
    }
    uint32_t first;
    GlobCharacter(pattern, plen, pos, first);
    if (pos == plen) {
      // no next character!
      return false;
    }
    uint32_t last = first;
    if (pattern[pos] == '-' && pos + 1 < plen && pattern[pos + 1] != ']') {
      // range! find the next character in the range
      ++pos;
      GlobCharacter(pattern, plen, pos, last);
    }
    found_match |= s >= first && s <= last;
  }
  // no end of bracket: invalid pattern
  return false;
}

}  // namespace

bool Glob(const char* string, idx_t slen, const char* pattern, idx_t plen,
          bool allow_question_mark) {
  idx_t sidx = 0;
  idx_t pidx = 0;
  idx_t star_pidx = 0;
  idx_t star_sidx = 0;
  bool has_star = false;
  // main matching loop
  while (sidx < slen) {
    bool matched = false;
    idx_t next_pidx = pidx;
    if (pidx < plen) {
      auto p = pattern[pidx];
      switch (p) {
        case '*': {
          // asterisk: match any set of characters
          pidx++;
          // skip any subsequent asterisks
          while (pidx < plen && pattern[pidx] == '*') {
            pidx++;
          }
          // if the asterisk is the last character, the pattern always matches
          if (pidx == plen) {
            return true;
          }
          has_star = true;
          // remember the pattern position right after '*', and the current
          // string position
          star_pidx = pidx;
          star_sidx = sidx;
          continue;
        }
        case '?':
          // when enabled: matches anything but null
          if (allow_question_mark) {
            uint32_t s;
            if (!GlobCharacter(string, slen, sidx, s)) {
              break;
            }
            pidx++;
            continue;
          }
          matched = string[sidx] == p;
          next_pidx = pidx + 1;
          break;
        case '[': {
          next_pidx = pidx + 1;
          idx_t next_sidx = sidx;
          uint32_t s;
          if (!GlobCharacter(string, slen, next_sidx, s)) {
            break;
          }
          bool valid_pattern;
          matched =
            GlobMatchesBracket(s, pattern, plen, next_pidx, valid_pattern);
          if (!valid_pattern) {
            return false;
          }
          if (matched) {
            sidx = next_sidx;
            pidx = next_pidx;
            continue;
          }
          break;
        }
        case '\\':
          // escape character, next character needs to match literally
          pidx++;
          // check that we still have a character remaining
          if (pidx == plen) {
            return false;
          }
          matched = string[sidx] == pattern[pidx];
          next_pidx = pidx + 1;
          break;
        default:
          // not a control character: characters need to match literally
          matched = string[sidx] == p;
          next_pidx = pidx + 1;
          break;
      }
    }
    if (matched) {
      sidx++;
      pidx = next_pidx;
      continue;
    }
    if (!has_star) {
      return false;
    }
    // backtrack: the last '*' consumes one more character and we retry from
    // there
    star_sidx++;
    sidx = star_sidx;
    pidx = star_pidx;
  }
  while (pidx < plen && pattern[pidx] == '*') {
    pidx++;
  }
  // we are finished only if we have consumed the full pattern
  return pidx == plen;
}

}  // namespace duckdb
