#pragma once

#include <bit>

#include "iresearch/common/swar.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/utils/simd.hpp"
#include "re2/literal_finder.h"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

//! Decodes one codepoint and returns its length - throws an InternalException on invalid UTF-8
idx_t DecodeCodepoint(const char *input, idx_t size, int32_t &codepoint);
void FillRepeated(ExpressionState &state, char *data, idx_t unit_size, idx_t size);
inline uint64_t Utf8ContinuationBytes(uint64_t word) {
	return word & ~(word << 1) & SwarWord::MSB;
}

template <idx_t N>
inline auto Utf8ContinuationLanes(const char *input) {
	return irs::simd::MoveMask(irs::simd::Load<irs::simd::Vec<int8_t, N>>(input) < int8_t(-64));
}

inline idx_t Utf8CharacterCount(const char *input, idx_t n) {
	if (n >= 32) {
		idx_t continuation = 0;
		idx_t i = 0;
		for (; i + 32 <= n; i += 32) {
			continuation += std::popcount(Utf8ContinuationLanes<32>(input + i));
		}
		const auto unseen = i == n ? uint32_t(0) : ~uint32_t(0) << (32 - (n - i));
		return n - continuation - std::popcount(Utf8ContinuationLanes<32>(input + n - 32) & unseen);
	}
	if (n >= 16) {
		const auto unseen = n == 16 ? uint16_t(0) : static_cast<uint16_t>(~uint32_t(0) << (32 - n));
		return n - std::popcount(Utf8ContinuationLanes<16>(input)) -
		       std::popcount(static_cast<uint16_t>(Utf8ContinuationLanes<16>(input + n - 16) & unseen));
	}
	if (n >= SwarWord::SIZE) {
		const auto unseen = n == SwarWord::SIZE ? uint64_t(0) : ~uint64_t(0) << ((2 * SwarWord::SIZE - n) * 8);
		return n - std::popcount(Utf8ContinuationBytes(Load<uint64_t>(const_data_ptr_cast(input)))) -
		       std::popcount(Utf8ContinuationBytes(Load<uint64_t>(const_data_ptr_cast(input + n - SwarWord::SIZE))) &
		                     unseen);
	}
	idx_t continuation = 0;
	for (idx_t i = 0; i < n; i++) {
		continuation += Utf8Proc::IsContinuation(input[i]);
	}
	return n - continuation;
}
idx_t SegmentedGraphemeCount(const char *input, idx_t size);
idx_t LowerCase(const char *input_data, idx_t input_length, char *result_data, idx_t result_capacity);
idx_t FindStrInStr(const string_t &haystack_s, const string_t &needle_s);
idx_t FindStrInStr(const unsigned char *haystack, idx_t haystack_size, const unsigned char *needle, idx_t needle_size);
idx_t FindStrInStr(const unsigned char *haystack, idx_t haystack_size, const unsigned char *needle, idx_t needle_size,
                   const duckdb_re2::LiteralFinder &finder);
inline std::string_view SubstringCodePoints(std::string_view input, idx_t skip, idx_t take) {
	if (take == 0) {
		return {};
	}
	const auto data = input.data();
	const auto end_char = skip + take;
	const auto needed = MinValue<idx_t>(input.size(), end_char);
	auto i = Utf8Proc::AsciiPrefix(data, needed);
	if (i == needed) {
		return input.substr(MinValue<idx_t>(skip, input.size()), take);
	}
	idx_t start = skip < i ? skip : input.size();
	idx_t end = input.size();
	idx_t chars = i;
	for (; i < input.size(); i++) {
		if (Utf8Proc::IsContinuation(data[i])) {
			continue;
		}
		if (chars == skip) {
			start = i;
		} else if (chars == end_char) {
			end = i;
			break;
		}
		chars++;
	}
	return start < end ? std::string_view(data + start, end - start) : std::string_view();
}
string_t SubstringASCII(Vector &result, string_t input, int64_t offset, int64_t length);
string_t SubstringUnicode(Vector &result, string_t input, int64_t offset, int64_t length);
string_t SubstringGrapheme(Vector &result, string_t input, int64_t offset, int64_t length);
//! Whether the offset and length are within the range supported by substring - it throws for values outside of it
bool SubstringInSupportedRange(int64_t offset, int64_t length);
std::unique_ptr<BaseStatistics> PropagateStringSliceStats(FunctionStatisticsInput &input, idx_t start_character_index,
                                                     optional_idx character_count);
//! Common util zonemap pruning for `prefix(s, constant)`.
FilterPropagateResult PrefixFilterPrune(const FunctionStatisticsPruneInput &input);

ScalarFunction GetStringContains();
DUCKDB_API bool Glob(const char *s, idx_t slen, const char *pattern, idx_t plen, bool allow_question_mark = true);

template <class TA, class TR>
static inline TR Length(TA input) {
	return UnsafeNumericCast<TR>(Utf8CharacterCount(input.GetData(), input.GetSize()));
}

template <class TA, class TR>
static inline TR GraphemeCount(TA input) {
	auto input_data = input.GetData();
	auto input_length = input.GetSize();
	if (Utf8Proc::AsciiPrefix(input_data, input_length) == input_length) {
		// ASCII: every byte is a grapheme cluster
		return UnsafeNumericCast<TR>(input_length);
	}
	return UnsafeNumericCast<TR>(SegmentedGraphemeCount(input_data, input_length));
}

} // namespace duckdb
