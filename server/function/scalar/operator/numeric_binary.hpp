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

#include <cmath>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {

struct DivideOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    D_ASSERT(right != 0);  // this should be checked before!
    return left / right;
  }
};

struct TryDivideOperator {
  template<typename T>
  static inline bool Operation(T left, T right, T& result) {
    D_ASSERT(right != 0);  // this should be checked before!
    // with a non-zero divisor, division only overflows for the minimum value
    // divided by -1
    if constexpr (NumericLimits<T>::IsSigned()) {
      if (left == NumericLimits<T>::Minimum() && right == T(-1)) {
        return false;
      }
    }
    result = DivideOperator::Operation<T, T, T>(left, right);
    return true;
  }
};

struct ModuloOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    D_ASSERT(right != 0);
    return left % right;
  }
};

template<>
float DivideOperator::Operation(float left, float right);
template<>
double DivideOperator::Operation(double left, double right);
template<>
hugeint_t DivideOperator::Operation(hugeint_t left, hugeint_t right);
template<>
interval_t DivideOperator::Operation(interval_t left, int64_t right);

template<>
float ModuloOperator::Operation(float left, float right);
template<>
double ModuloOperator::Operation(double left, double right);
template<>
hugeint_t ModuloOperator::Operation(hugeint_t left, hugeint_t right);

}  // namespace duckdb
