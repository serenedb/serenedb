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

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>

#include "iresearch/types/operator/comparison.hpp"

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

template<>
inline float Min::Operation(float left, float right) {
  return std::fmin(left, right);
}

template<>
inline double Min::Operation(double left, double right) {
  return std::fmin(left, right);
}

template<>
inline float Max::Operation(float left, float right) {
  return __builtin_elementwise_maximum(left, right);
}

template<>
inline double Max::Operation(double left, double right) {
  return __builtin_elementwise_maximum(left, right);
}

struct LogicalAnd {
  template<typename T>
  static T Operation(T left, T right) {
    return left && right;
  }
};

struct LogicalOr {
  template<typename T>
  static T Operation(T left, T right) {
    return left || right;
  }
};

struct BitAnd {
  template<typename T>
  static T Operation(T left, T right) {
    return left & right;
  }
};

struct BitOr {
  template<typename T>
  static T Operation(T left, T right) {
    return left | right;
  }
};

struct BitXor {
  template<typename T>
  static T Operation(T left, T right) {
    return left ^ right;
  }
};

}  // namespace duckdb
