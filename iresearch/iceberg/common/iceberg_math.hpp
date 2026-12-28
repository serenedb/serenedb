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

#include <cstdint>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/types/interval.hpp"

namespace duckdb {

//! mathematical floor of a/b. Works for negative divisors; C++ `/`
//! truncates toward zero, so we adjust when signs differ and there is a
//! remainder. Undefined if b == 0.
inline int64_t IcebergFloorDiv(int64_t a, int64_t b) {
  D_ASSERT(b != 0);
  int64_t res = a / b;
  if ((a ^ b) < 0 && (res * b != a)) {
    res--;
  }
  return res;
}

//! Iceberg DateTimeUtil.nanosToMicros uses Math.floorDiv(nanos, 1000).
inline int64_t IcebergNanosToMicrosFloor(int64_t nanos) {
  return IcebergFloorDiv(nanos, Interval::NANOS_PER_MICRO);
}

}  // namespace duckdb
