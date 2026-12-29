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

#include <functional>
#include <type_traits>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/expression/state.hpp"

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
      if (InRange{}(value, end) && add(value, step) == value) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("a step of ", Interval::ToString(step),
                  " does not advance the range from ",
                  Timestamp::ToString(timestamp_t(value)),
                  std::is_same_v<T, timestamp_tz_t> ? "+00" : ""));
      }
      if (length > NumericLimits<uint32_t>::Maximum()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Lists larger than 2^32 elements are not supported"));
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Interval infinite bounds not supported"));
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
