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

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

struct NegateOperator {
  template<typename T>
  static bool CanNegate(T input) {
    using Limits = NumericLimits<T>;
    if (!Limits::IsSigned()) {
      return input == T(0);
    }
    return Limits::Minimum() != input;
  }

  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    if (!CanNegate<TA>(input)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Overflow in negation of numeric value!"));
    }
    return static_cast<TR>(-static_cast<TR>(input));
  }
};

// Specialization for floating point (always negatable)
template<>
inline bool NegateOperator::CanNegate(float input) {
  return true;
}
template<>
inline bool NegateOperator::CanNegate(double input) {
  return true;
}

}  // namespace duckdb
