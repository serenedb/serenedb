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

#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/function/function_set.hpp"

namespace duckdb {

struct ToSecondsOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.months = 0;
    result.days = 0;
    if (!TryMultiplyOperator::Operation<TA, int64_t, int64_t>(
          input, Interval::MICROS_PER_SEC, result.micros)) {
      throw OutOfRangeException("Interval value %s seconds out of range",
                                NumericHelper::ToString(input));
    }
    return result;
  }
};

}  // namespace duckdb
