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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

//! Monotonicity of a function in one argument (other args held constant).
enum class Monotonicity : uint8_t {
  UNKNOWN = 0,
  CONSTANT,
  NON_DECREASING,
  STRICTLY_INCREASING,
  NON_INCREASING,
  STRICTLY_DECREASING,
  NON_DECREASING_ABOVE_ZERO,
};

//! Per-argument metadata for a scalar function.
struct ArgProperties {
  Monotonicity monotonicity = Monotonicity::UNKNOWN;

  ArgProperties& StrictlyIncreasing() {
    monotonicity = Monotonicity::STRICTLY_INCREASING;
    return *this;
  }
  ArgProperties& NonDecreasing() {
    monotonicity = Monotonicity::NON_DECREASING;
    return *this;
  }
  ArgProperties& NonDecreasingAboveZero() {
    monotonicity = Monotonicity::NON_DECREASING_ABOVE_ZERO;
    return *this;
  }
  ArgProperties& StrictlyDecreasing() {
    monotonicity = Monotonicity::STRICTLY_DECREASING;
    return *this;
  }
  ArgProperties& NonIncreasing() {
    monotonicity = Monotonicity::NON_INCREASING;
    return *this;
  }
  ArgProperties& Constant() {
    monotonicity = Monotonicity::CONSTANT;
    return *this;
  }
};

constexpr bool IsMonotonicIncreasing(Monotonicity m) {
  return m == Monotonicity::NON_DECREASING ||
         m == Monotonicity::STRICTLY_INCREASING;
}
constexpr bool IsMonotonicDecreasing(Monotonicity m) {
  return m == Monotonicity::NON_INCREASING ||
         m == Monotonicity::STRICTLY_DECREASING;
}
constexpr bool IsKnownMonotonic(Monotonicity m) {
  return m != Monotonicity::UNKNOWN &&
         m != Monotonicity::NON_DECREASING_ABOVE_ZERO;
}
constexpr bool IsStrict(Monotonicity m) {
  return m == Monotonicity::STRICTLY_INCREASING ||
         m == Monotonicity::STRICTLY_DECREASING;
}

}  // namespace duckdb
