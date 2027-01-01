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

#include <type_traits>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

struct NegateOperator {
  template<typename T>
  static bool CanNegate(T input) {
    using Limits = NumericLimits<T>;
    if constexpr (std::is_floating_point_v<T>) {
      return true;
    } else if constexpr (Limits::IsSigned()) {
      return input != Limits::Minimum();
    } else {
      return input == T(0);
    }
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

}  // namespace duckdb
