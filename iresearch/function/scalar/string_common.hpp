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

#pragma once

#include <algorithm>
#include <bit>

#include "iresearch/common/typedefs.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/utf8_grapheme.hpp"
#include "iresearch/utils/utf8_utils.hpp"
#include "re2/literal_finder.h"

namespace duckdb {

//! Decodes one codepoint and returns its length - throws an InternalException
//! on invalid UTF-8
idx_t DecodeCodepoint(const char* input, idx_t size, int32_t& codepoint);
void FillRepeated(ExpressionState& state, char* data, idx_t unit_size,
                  idx_t size);
template<idx_t N, typename Visit>
IRS_FORCE_INLINE void VisitUtf8Lanes(const char* input, idx_t n,
                                     Visit&& visit) {
  const auto leads = [input](idx_t at) -> uint64_t {
    return irs::simd::MoveMask(
      irs::simd::Load<irs::simd::Vec<int8_t, N>>(input + at) >= int8_t(-64));
  };
  idx_t i = 0;
  for (; i + N <= n; i += N) {
    if (visit(i, leads(i))) {
      return;
    }
  }
  if (i != n) {
    visit(i, leads(n - N) >> (N - (n - i)));
  }
}

template<typename Visit>
IRS_FORCE_INLINE void VisitUtf8Leads(const char* input, idx_t n,
                                     Visit&& visit) {
  if (n >= 32) {
    VisitUtf8Lanes<32>(input, n, visit);
  } else if (n >= 16) {
    VisitUtf8Lanes<16>(input, n, visit);
  } else if (n >= 8) {
    VisitUtf8Lanes<8>(input, n, visit);
  } else {
    uint64_t leads = 0;
    for (idx_t i = 0; i < n; i++) {
      leads |= uint64_t(!irs::utf8_utils::IsContinuation(input[i])) << i;
    }
    visit(0, leads);
  }
}

inline idx_t Utf8CharacterCount(const char* input, idx_t n) {
  idx_t count = 0;
  VisitUtf8Leads(input, n, [&](idx_t, uint64_t leads) {
    count += std::popcount(leads);
    return false;
  });
  return count;
}

inline idx_t Utf8CharacterStart(const char* input, idx_t n, idx_t character) {
  idx_t start = n;
  VisitUtf8Leads(input, n, [&](idx_t at, uint64_t leads) {
    const idx_t count = std::popcount(leads);
    if (character >= count) {
      character -= count;
      return false;
    }
    for (; character != 0; character--) {
      leads &= leads - 1;
    }
    start = at + std::countr_zero(leads);
    return true;
  });
  return start;
}

inline idx_t CharacterOffset(const char* data, idx_t size, idx_t chars) {
  const auto ascii = irs::utf8_utils::AsciiPrefix(data, std::min(size, chars));
  return ascii == chars ? chars
                        : ascii + Utf8CharacterStart(data + ascii, size - ascii,
                                                     chars - ascii);
}

template<typename Write>
string_t WriteBoundedString(StringHeap& heap, size_t size, size_t bound,
                            Write&& write) {
  char local[64];
  if (size <= string_t::INLINE_LENGTH && bound <= sizeof(local)) {
    return heap.AddBlob(local, write(local));
  }
  auto& arena = heap.GetAllocator();
  auto data = arena.Allocate(bound);
  const size_t length = write(char_ptr_cast(data));
  SDB_ASSERT(length <= bound);
  if (length <= string_t::INLINE_LENGTH) {
    const string_t result(const_char_ptr_cast(data),
                          UnsafeNumericCast<uint32_t>(length));
    arena.ShrinkHead(bound);
    return result;
  }
  if (length > string_t::MAX_STRING_SIZE) {
    string_t::ThrowTooLarge(length);
  }
  arena.ShrinkHead(bound - length);
  return string_t(const_char_ptr_cast(data),
                  UnsafeNumericCast<uint32_t>(length));
}
inline idx_t FindByte(const unsigned char* haystack, idx_t haystack_size,
                      unsigned char byte) {
  const auto location =
    static_cast<const unsigned char*>(memchr(haystack, byte, haystack_size));
  return location ? UnsafeNumericCast<idx_t>(location - haystack)
                  : DConstants::INVALID_INDEX;
}
inline bool UseFinder(idx_t haystack_size, idx_t needle_size) {
  return needle_size > 1 && haystack_size >= needle_size + 31;
}
idx_t FindWithFinder(const re2::LiteralFinder& finder,
                     absl::string_view literal, const unsigned char* haystack,
                     idx_t haystack_size);
idx_t FindShort(const unsigned char* haystack, idx_t haystack_size,
                const unsigned char* needle, idx_t needle_size);
idx_t FindSeveralBytes(const unsigned char* haystack, idx_t haystack_size,
                       const unsigned char* needle, idx_t needle_size);
idx_t FindStrInStr(const string_t& haystack_s, const string_t& needle_s);
inline idx_t FindStrInStr(const unsigned char* haystack, idx_t haystack_size,
                          const unsigned char* needle, idx_t needle_size) {
  D_ASSERT(needle_size > 0);
  return needle_size == 1
           ? FindByte(haystack, haystack_size, *needle)
           : FindSeveralBytes(haystack, haystack_size, needle, needle_size);
}
inline idx_t FindStrInStr(const unsigned char* haystack, idx_t haystack_size,
                          const unsigned char* needle, idx_t needle_size,
                          const re2::LiteralFinder& finder) {
  D_ASSERT(needle_size > 0);
  if (needle_size == 1) {
    return FindByte(haystack, haystack_size, *needle);
  }
  if (UseFinder(haystack_size, needle_size)) {
    const absl::string_view literal(const_char_ptr_cast(needle), needle_size);
    return FindWithFinder(finder, literal, haystack, haystack_size);
  }
  return FindShort(haystack, haystack_size, needle, needle_size);
}
inline std::string_view SubstringCodePoints(std::string_view input, idx_t skip,
                                            idx_t take) {
  if (irs::utf8_utils::IsAscii(input.data(),
                               std::min<idx_t>(input.size(), skip + take))) {
    return input.substr(std::min<idx_t>(skip, input.size()), take);
  }
  if (skip != 0) {
    input.remove_prefix(Utf8CharacterStart(input.data(), input.size(), skip));
  }
  return input.substr(0, Utf8CharacterStart(input.data(), input.size(), take));
}
string_t SubstringASCII(Vector& result, const string_t& input, int64_t offset,
                        int64_t length);
string_t SubstringUnicode(Vector& result, const string_t& input, int64_t offset,
                          int64_t length);
string_t SubstringGrapheme(Vector& result, const string_t& input,
                           int64_t offset, int64_t length);
//! Whether the offset and length are within the range supported by substring -
//! it throws for values outside of it
bool SubstringInSupportedRange(int64_t offset, int64_t length);
std::unique_ptr<BaseStatistics> PropagateStringSliceStats(
  FunctionStatisticsInput& input, idx_t start_character_index,
  optional_idx character_count);
//! Common util zonemap pruning for `prefix(s, constant)`.
FilterPropagateResult PrefixFilterPrune(
  const FunctionStatisticsPruneInput& input);

ScalarFunction GetStringContains();
bool Glob(const char* s, idx_t slen, const char* pattern, idx_t plen,
          bool allow_question_mark = true);

inline bool IsAscii(const string_t& text) {
  return text.IsInlined()
           ? !irs::simd::AnyHighBit(std::bit_cast<irs::simd::U8x16>(text))
           : irs::utf8_utils::IsAscii(text.GetData(), text.GetSize());
}

template<typename TA, typename TR>
static inline TR Length(const TA& input) {
  if (input.IsInlined()) {
    const auto text = std::bit_cast<irs::simd::U8x16>(input);
    return UnsafeNumericCast<TR>(
      input.GetSize() -
      irs::simd::CountTrue((text & uint8_t(0xC0)) == uint8_t(0x80)));
  }
  return UnsafeNumericCast<TR>(
    Utf8CharacterCount(input.GetData(), input.GetSize()));
}

template<typename TA, typename TR>
static inline TR GraphemeCount(const TA& input) {
  if (IsAscii(input)) {
    // ASCII: every byte is a grapheme cluster
    return UnsafeNumericCast<TR>(input.GetSize());
  }
  return UnsafeNumericCast<TR>(
    irs::utf8_utils::CountGraphemes(input.GetData(), input.GetSize()));
}

}  // namespace duckdb
