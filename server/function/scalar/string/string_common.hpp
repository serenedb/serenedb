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

#include <algorithm>
#include <bit>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/icu/utf8_grapheme.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "re2/literal_finder.h"
#include "server/function/scalar_function.hpp"

namespace duckdb {

//! Decodes one codepoint and returns its length - throws an InternalException
//! on invalid UTF-8
idx_t DecodeCodepoint(const char* input, idx_t size, int32_t& codepoint);
void FillRepeated(ExpressionState& state, char* data, idx_t unit_size,
                  idx_t size);
inline uint64_t Utf8ContinuationBytes(uint64_t word) {
  return word & ~(word << 1) & SwarWord::MSB;
}

inline idx_t Utf8CharacterCount(const char* input, idx_t n) {
  idx_t continuation = 0;
  idx_t i = 0;
  for (; i + SwarWord::SIZE <= n; i += SwarWord::SIZE) {
    continuation += std::popcount(
      Utf8ContinuationBytes(Load<uint64_t>(const_data_ptr_cast(input + i))));
  }
  if (i == n) {
    return n - continuation;
  }
  if (n >= SwarWord::SIZE) {
    const auto unseen = ~uint64_t(0) << ((SwarWord::SIZE - (n - i)) * 8);
    const auto last =
      Load<uint64_t>(const_data_ptr_cast(input + n - SwarWord::SIZE));
    return n - continuation -
           std::popcount(Utf8ContinuationBytes(last) & unseen);
  }
  for (; i < n; i++) {
    continuation += irs::utf8_utils::IsContinuation(input[i]);
  }
  return n - continuation;
}

static inline idx_t Utf8CharacterOffset(const char* data, idx_t size,
                                        idx_t chars) {
  auto ascii = irs::utf8_utils::AsciiPrefix(data, std::min(size, chars));
  if (ascii == chars) {
    return chars;
  }
  idx_t seen = ascii;
  for (idx_t i = ascii; i < size; i++) {
    if (!irs::utf8_utils::IsContinuation(data[i])) {
      if (seen == chars) {
        return i;
      }
      seen++;
    }
  }
  return size;
}

static inline std::pair<idx_t, idx_t> Utf8PrefixCount(const idx_t len,
                                                      const char* data,
                                                      const idx_t size) {
  if (size <= len) {
    return std::pair<idx_t, idx_t>(size, Utf8CharacterCount(data, size));
  }
  auto nbytes = Utf8CharacterOffset(data, size, len);
  return std::pair<idx_t, idx_t>(
    nbytes, nbytes == size ? Utf8CharacterCount(data, size) : len);
}

inline idx_t CharacterOffset(const char* data, idx_t size, idx_t chars) {
  return Utf8CharacterOffset(data, size, chars);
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

template<typename Block>
bool HasNonAsciiOrCarriageReturn(const Block& bytes) {
  return irs::simd::AnyHighBit(bytes |
                               std::bit_cast<Block>(bytes == uint8_t('\r')));
}

inline bool EveryByteIsGrapheme(std::string_view text) {
  using Block = irs::simd::U8x32;
  using HalfBlock = irs::simd::U8x16;
  const auto last = text.data() + text.size();
  if (text.size() <= SwarEnds::MAX_TEXT_SIZE) {
    return !HasNonAsciiOrCarriageReturn(
      std::bit_cast<HalfBlock>(SwarEnds(text)));
  }
  if (text.size() < sizeof(Block)) {
    return !HasNonAsciiOrCarriageReturn(
             irs::simd::Load<HalfBlock>(text.data())) &&
           !HasNonAsciiOrCarriageReturn(
             irs::simd::Load<HalfBlock>(last - sizeof(HalfBlock)));
  }
  for (auto pos = text.data(); pos < last - sizeof(Block);
       pos += sizeof(Block)) {
    if (HasNonAsciiOrCarriageReturn(irs::simd::Load<Block>(pos))) {
      return false;
    }
  }
  return !HasNonAsciiOrCarriageReturn(
    irs::simd::Load<Block>(last - sizeof(Block)));
}

inline bool EveryByteIsGrapheme(const string_t& text) {
  return text.IsInlined()
           ? !HasNonAsciiOrCarriageReturn(std::bit_cast<irs::simd::U8x16>(text))
           : EveryByteIsGrapheme(text.AsView());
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
  if (EveryByteIsGrapheme(input)) {
    return UnsafeNumericCast<TR>(input.GetSize());
  }
  return UnsafeNumericCast<TR>(
    irs::utf8_utils::CountGraphemes(input.GetData(), input.GetSize()));
}

}  // namespace duckdb
