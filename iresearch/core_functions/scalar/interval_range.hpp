#pragma once

#include <functional>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/execution/expression_executor_state.hpp"

namespace duckdb {

constexpr idx_t RANGE_CHECK_ELEMENTS = 1 << 20;

template <typename T, typename Add>
uint64_t IntervalRangeLength(T value, T end, interval_t step, bool inclusive_bound, ExpressionState &state, Add &&add) {
	constexpr interval_t ZERO {0, 0, 0};
	constexpr uint64_t STEPS_PER_CHECK = 1024;
	if (step == ZERO) {
		return 0;
	}
	if (!value.IsFinite() || !end.IsFinite()) {
		throw InvalidInputException("Interval infinite bounds not supported");
	}
	const auto count_steps = [&](auto in_range) {
		uint64_t length = 0;
		while (in_range(value, end)) {
			const auto next = add(value, step);
			if (++length % STEPS_PER_CHECK == 0) {
				if (next == value || length > NumericLimits<uint32_t>::Maximum()) {
					throw InvalidInputException("Lists larger than 2^32 elements are not supported");
				}
				state.InterruptCheck();
			}
			value = next;
		}
		return length;
	};
	if (step > ZERO) {
		return inclusive_bound ? count_steps(std::less_equal<T> {}) : count_steps(std::less<T> {});
	}
	return inclusive_bound ? count_steps(std::greater_equal<T> {}) : count_steps(std::greater<T> {});
}

} // namespace duckdb
