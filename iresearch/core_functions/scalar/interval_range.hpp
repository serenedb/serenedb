#pragma once

#include "iresearch/common/exception.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/execution/expression_executor_state.hpp"

namespace duckdb {

constexpr idx_t RANGE_CHECK_ELEMENTS = 1 << 20;

template <typename T, typename Add>
uint64_t IntervalRangeLength(T value, T end, interval_t step, bool inclusive_bound, ExpressionState &state, Add &&add) {
	constexpr interval_t ZERO {0, 0, 0};
	if (step == ZERO) {
		return 0;
	}
	if (!value.IsFinite() || !end.IsFinite()) {
		throw InvalidInputException("Interval infinite bounds not supported");
	}
	const bool is_positive = step > ZERO;
	const auto in_range = [&] {
		if (value == end) {
			return inclusive_bound;
		}
		return is_positive ? value < end : value > end;
	};
	uint64_t length = 0;
	while (in_range()) {
		const auto next = add(value, step);
		length++;
		if (next == value || length > NumericLimits<uint32_t>::Maximum()) {
			throw InvalidInputException("Lists larger than 2^32 elements are not supported");
		}
		if (length % RANGE_CHECK_ELEMENTS == 0) {
			state.InterruptCheck();
		}
		value = next;
	}
	return length;
}

} // namespace duckdb
