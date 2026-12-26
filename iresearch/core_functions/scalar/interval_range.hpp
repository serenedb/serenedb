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

#include <functional>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/execution/expression_executor_state.hpp"

namespace duckdb {

constexpr idx_t RANGE_CHECK_ELEMENTS = 1 << 20;

template<typename InRange, typename T, typename Add>
uint64_t CountRangeSteps(T value, const T end, const interval_t step,
                         ExpressionState& state, Add& add) {
  constexpr uint64_t STEPS_PER_CHECK = 1024;
  uint64_t length = 0;
  while (InRange{}(value, end)) {
    value = add(value, step);
    if (++length % STEPS_PER_CHECK == 0) {
      const bool stands_still =
        InRange{}(value, end) && add(value, step) == value;
      if (stands_still || length > NumericLimits<uint32_t>::Maximum()) {
        throw InvalidInputException(
          "Lists larger than 2^32 elements are not supported");
      }
      state.InterruptCheck();
    }
  }
  return length;
}

template<typename T, typename Add>
uint64_t IntervalRangeLength(T start, T end, interval_t step,
                             bool inclusive_bound, ExpressionState& state,
                             Add&& add) {
  constexpr interval_t ZERO{0, 0, 0};
  const bool is_positive = step > ZERO;
  if (!is_positive && !(step < ZERO)) {
    return 0;
  }
  if (!start.IsFinite() || !end.IsFinite()) {
    throw InvalidInputException("Interval infinite bounds not supported");
  }
  if (is_positive) {
    return inclusive_bound
             ? CountRangeSteps<std::less_equal<T>>(start, end, step, state, add)
             : CountRangeSteps<std::less<T>>(start, end, step, state, add);
  }
  return inclusive_bound
           ? CountRangeSteps<std::greater_equal<T>>(start, end, step, state,
                                                    add)
           : CountRangeSteps<std::greater<T>>(start, end, step, state, add);
}

}  // namespace duckdb
