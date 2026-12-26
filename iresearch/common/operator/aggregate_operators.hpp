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

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>

#include "iresearch/common/operator/comparison_operators.hpp"

namespace duckdb {

struct Min {
  template<typename T>
  static inline T Operation(T left, T right) {
    return LessThan::Operation(left, right) ? left : right;
  }
};

struct Max {
  template<typename T>
  static inline T Operation(T left, T right) {
    return GreaterThan::Operation(left, right) ? left : right;
  }
};

#if defined(__clang__)
#if __has_builtin(__builtin_elementwise_maximum)
#define DUCKDB_NATIVE_FLOAT_MINMAX
#endif
#endif

template<typename T>
inline T MinFloatingPoint(T left, T right) {
#ifdef DUCKDB_NATIVE_FLOAT_MINMAX
  return std::fmin(left, right);
#else
  if (std::isnan(left)) {
    return right;
  }
  if (std::isnan(right)) {
    return left;
  }
  return right > left ? left : right;
#endif
}

template<typename T>
inline T MaxFloatingPoint(T left, T right) {
#ifdef DUCKDB_NATIVE_FLOAT_MINMAX
  return __builtin_elementwise_maximum(left, right);
#else
  if (std::isnan(left)) {
    return left;
  }
  if (std::isnan(right)) {
    return right;
  }
  return right < left ? left : right;
#endif
}

template<>
inline float Min::Operation(float left, float right) {
  return MinFloatingPoint<float>(left, right);
}

template<>
inline double Min::Operation(double left, double right) {
  return MinFloatingPoint<double>(left, right);
}

template<>
inline float Max::Operation(float left, float right) {
  return MaxFloatingPoint<float>(left, right);
}

template<>
inline double Max::Operation(double left, double right) {
  return MaxFloatingPoint<double>(left, right);
}

struct LogicalAnd {
  template<typename T>
  static inline T Operation(T left, T right) {
    return left && right;
  }
};

struct LogicalOr {
  template<typename T>
  static inline T Operation(T left, T right) {
    return left || right;
  }
};

struct BitAnd {
  template<typename T>
  static inline T Operation(T left, T right) {
    return left & right;
  }
};

struct BitOr {
  template<typename T>
  static inline T Operation(T left, T right) {
    return left | right;
  }
};

struct BitXor {
  template<typename T>
  static inline T Operation(T left, T right) {
    return left ^ right;
  }
};

}  // namespace duckdb
