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

namespace duckdb {

struct PickLeft {
  template<typename T>
  static inline T Operation(T left, T right) {
    return left;
  }
};

struct PickRight {
  template<typename T>
  static inline T Operation(T left, T right) {
    return right;
  }
};

struct NOP {
  template<typename T>
  static inline T Operation(T left) {
    return left;
  }
};

struct ConstantZero {
  template<typename T>
  static inline T Operation(T left, T right) {
    return 0;
  }
};

struct ConstantOne {
  template<typename T>
  static inline T Operation(T left, T right) {
    return 1;
  }
};

struct AddOne {
  template<typename T>
  static inline T Operation(T left, T right) {
    return right + 1;
  }
};

}  // namespace duckdb
