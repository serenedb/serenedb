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

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <bit>
#include <utility>

#include "iresearch/types/statistics/string.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/icu/utf8_count.hpp"
#include "iresearch/utils/icu/utf8_grapheme.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "re2/literal_finder.h"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

idx_t DecodeCodepoint(const char* input, idx_t size, int32_t& codepoint);
//! Writes a pattern whose wildcards are escaped by 'escape' as one with
//! backslashes, which takes up to twice its size, and returns the length
idx_t WithBackslashEscape(std::string_view pattern, std::string_view escape,
                          char* result);
void FillRepeated(ExpressionState& state, char* data, idx_t unit_size,
                  idx_t size);
inline string_t ConcatInlined(const string_t& a, const string_t& b) {
  D_ASSERT(a.GetSize() + b.GetSize() <= string_t::INLINE_LENGTH);
  constexpr auto LENGTH_BITS = 8 * (sizeof(string_t) - string_t::INLINE_LENGTH);
  const auto appended = std::bit_cast<__uint128_t>(b) >>
                        LENGTH_BITS << (8 * a.GetSize()) << LENGTH_BITS;
  return std::bit_cast<string_t>(std::bit_cast<__uint128_t>(a) + b.GetSize() +
                                 appended);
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
idx_t FindStrInStr(const string_t& haystack_s, const string_t& needle_s);
inline idx_t FindSeveralBytes(const unsigned char* haystack,
                              idx_t haystack_size, const unsigned char* needle,
                              idx_t needle_size,
                              const re2::LiteralFinder& finder) {
  if (UseFinder(haystack_size, needle_size)) {
    const absl::string_view literal(const_char_ptr_cast(needle), needle_size);
    return FindWithFinder(finder, literal, haystack, haystack_size);
  }
  return FindShort(haystack, haystack_size, needle, needle_size);
}
inline idx_t FindStrInStr(const unsigned char* haystack, idx_t haystack_size,
                          const unsigned char* needle, idx_t needle_size,
                          const re2::LiteralFinder& finder) {
  D_ASSERT(needle_size > 0);
  return needle_size == 1 ? FindByte(haystack, haystack_size, *needle)
                          : FindSeveralBytes(haystack, haystack_size, needle,
                                             needle_size, finder);
}

class NeedleFinder {
 public:
  explicit NeedleFinder(const Vector& needles)
    : _constant(needles.GetVectorType() == VectorType::CONSTANT_VECTOR) {}

  const re2::LiteralFinder& Get(const string_t& needle, idx_t haystack_size) {
    if (!_built && UseFinder(haystack_size, needle.GetSize())) {
      _finder = re2::LiteralFinder(needle.AsView());
      _built = _constant;
    }
    return _finder;
  }

  idx_t Find(const string_t& haystack, const string_t& needle) {
    const auto haystack_size = haystack.GetSize();
    const auto needle_size = needle.GetSize();
    if (needle_size == 0) {
      return 0;
    }
    return FindStrInStr(const_uchar_ptr_cast(haystack.GetData()), haystack_size,
                        const_uchar_ptr_cast(needle.GetData()), needle_size,
                        Get(needle, haystack_size));
  }

 private:
  re2::LiteralFinder _finder;
  bool _constant;
  bool _built = false;
};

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
inline bool LongerThanEveryText(const BaseStatistics& stats, idx_t size) {
  return StringStats::HasMaxStringLength(stats) &&
         StringStats::MaxStringLength(stats) < size;
}
//! Pruning of a filter on a text and a constant pattern: 'prune' decides it
//! from the statistics of the text and the pattern when neither is always NULL
template<typename Prune>
FilterPropagateResult PruneByPattern(const FunctionStatisticsPruneInput& input,
                                     Prune&& prune) {
  auto& children = input.function.GetChildren();
  const auto* pattern = children.size() < 2
                          ? nullptr
                          : BoundConstantExpression::TryGet(*children[1]);
  const auto* stats = input.ChildStats(0);
  if (!pattern || !stats ||
      stats->GetStatsType() != StatisticsType::STRING_STATS) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (!stats->CanHaveNoNull() || pattern->IsNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  return prune(*stats, StringValue::Get(*pattern));
}
//! Common util zonemap pruning for `prefix(s, constant)`.
FilterPropagateResult PrefixFilterPrune(
  const FunctionStatisticsPruneInput& input);

inline bool StartsWith(const string_t& str, const string_t& pattern) {
  const auto size = pattern.GetSize();
  if (size > str.GetSize()) {
    return false;
  }
  const auto head = absl::little_endian::Load32(str.GetPrefix()) ^
                    absl::little_endian::Load32(pattern.GetPrefix());
  if (size <= string_t::PREFIX_LENGTH) {
    return (head & ((uint64_t{1} << (8 * size)) - 1)) == 0;
  }
  if (head) {
    return false;
  }
  const auto differences = [text = str.GetData(),
                            prefix = pattern.GetData()](idx_t at) {
    return absl::little_endian::Load64(text + at) ^
           absl::little_endian::Load64(prefix + at);
  };
  const auto next = differences(string_t::PREFIX_LENGTH);
  if (size <= string_t::INLINE_LENGTH) {
    return next << (8 * (string_t::INLINE_LENGTH - size)) == 0;
  }
  if (next) {
    return false;
  }
  const auto last = size - sizeof(uint64_t);
  for (auto at = string_t::INLINE_LENGTH; at < last; at += sizeof(uint64_t)) {
    if (differences(at)) {
      return false;
    }
  }
  return !differences(last);
}

struct StartsWithOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(const TA& left, const TB& right) {
    return StartsWith(left, right);
  }
};

ScalarFunction GetStringContains();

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
static inline TR GraphemeCount(const TA& input) {
  if (EveryByteIsGrapheme(input)) {
    return UnsafeNumericCast<TR>(input.GetSize());
  }
  return UnsafeNumericCast<TR>(
    irs::utf8_utils::CountGraphemes(input.GetData(), input.GetSize()));
}

}  // namespace duckdb
