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

#include "iresearch/types/value.hpp"

namespace duckdb {

struct ValueOperations {
  //===--------------------------------------------------------------------===//
  // Comparison Operations
  //===--------------------------------------------------------------------===//
  // A == B
  static bool Equals(const Value& left, const Value& right);
  // A > B
  static bool GreaterThan(const Value& left, const Value& right);
  // A >= B
  static bool GreaterThanEquals(const Value& left, const Value& right) {
    return !ValueOperations::GreaterThan(right, left);
  }
  // A < B
  static bool LessThan(const Value& left, const Value& right) {
    return ValueOperations::GreaterThan(right, left);
  }
  // A <= B
  static bool LessThanEquals(const Value& left, const Value& right) {
    return !ValueOperations::GreaterThan(left, right);
  }
  //===--------------------------------------------------------------------===//
  // Distinction Operations
  //===--------------------------------------------------------------------===//
  // A == B, NULLs equal
  static bool NotDistinctFrom(const Value& left, const Value& right);
  // A != B, NULLs equal
  static bool DistinctFrom(const Value& left, const Value& right) {
    return !ValueOperations::NotDistinctFrom(left, right);
  }
  // A > B, NULLs last
  static bool DistinctGreaterThan(const Value& left, const Value& right);
  // A < B, NULLs last
  static bool DistinctLessThan(const Value& left, const Value& right) {
    return ValueOperations::DistinctGreaterThan(right, left);
  }
};

}  // namespace duckdb
