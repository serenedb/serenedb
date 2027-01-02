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
#include <absl/strings/match.h>

#include <cstring>
#include <string_view>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

inline const ByteSet QUOTE_BYTES("\"'(),:=[\\]{}");

inline constexpr std::string_view NULL_TEXT = "NULL";

IRS_FORCE_INLINE inline bool NeedsQuotes(std::string_view text,
                                         const ByteSet& quote_bytes) {
  return text.empty() || absl::ascii_isspace(text.front()) ||
         absl::ascii_isspace(text.back()) ||
         absl::EqualsIgnoreCase(text, "null") || quote_bytes.In(text);
}

inline idx_t QuotedLength(std::string_view text) {
  return text.size() + CountSpecials(text, MatchAny('\'', '\\')) + 2;
}

inline char* WriteQuotedText(char* out, std::string_view text) {
  *out = '\'';
  char* end = WritePrefixed(out + 1, text, MatchAny('\'', '\\'), '\\');
  *end++ = '\'';
  return end;
}

IRS_FORCE_INLINE inline idx_t StringLength(std::string_view text,
                                           const ByteSet* quote_bytes,
                                           bool& needs_quotes) {
  needs_quotes = quote_bytes && NeedsQuotes(text, *quote_bytes);
  return needs_quotes ? QuotedLength(text) : text.size();
}

IRS_FORCE_INLINE inline char* WriteString(char* out, std::string_view text,
                                          bool needs_quotes) {
  if (needs_quotes) {
    return WriteQuotedText(out, text);
  }
  memcpy(out, text.data(), text.size());
  return out + text.size();
}

IRS_FORCE_INLINE inline char* WriteNullText(char* out) {
  memcpy(out, NULL_TEXT.data(), NULL_TEXT.size());
  return out + NULL_TEXT.size();
}

template<typename WRITE>
IRS_FORCE_INLINE string_t WriteTextUpTo(ArenaAllocator& arena,
                                        irs::ScratchVector<char>& long_text,
                                        idx_t max_length, WRITE&& write) {
  constexpr idx_t MAX_RESERVED = idx_t(1) << 20;
  const bool in_place = max_length <= MAX_RESERVED;
  char* const begin = in_place ? char_ptr_cast(arena.Allocate(max_length))
                               : irs::RoomFor(long_text, max_length);
  const std::string_view text(begin, write(begin));
  SDB_ASSERT(text.size() <= max_length);
  return in_place ? StringVector::FinalizeShrinkableBuffer(
                      arena, data_ptr_cast(begin), max_length, text.size())
                  : arena.MakeString(text);
}

}  // namespace duckdb
