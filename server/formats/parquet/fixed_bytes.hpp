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

#include <cstring>

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

template<idx_t SIZE, bool SIGNED = false>
struct FixedBytes {
  data_t bytes[SIZE];

  static FixedBytes Lowest() {
    FixedBytes result;
    memset(result.bytes, 0, SIZE);
    if constexpr (SIGNED) {
      result.bytes[0] = 0x80;
    }
    return result;
  }

  static FixedBytes Highest() {
    FixedBytes result;
    memset(result.bytes, 0xFF, SIZE);
    if constexpr (SIGNED) {
      result.bytes[0] = 0x7F;
    }
    return result;
  }

  friend bool operator<(const FixedBytes& lhs, const FixedBytes& rhs) {
    if constexpr (SIGNED) {
      const auto left = static_cast<int8_t>(lhs.bytes[0]);
      const auto right = static_cast<int8_t>(rhs.bytes[0]);
      if (left != right) {
        return left < right;
      }
    }
    return memcmp(lhs.bytes, rhs.bytes, SIZE) < 0;
  }
};

using ParquetUUIDBytes = FixedBytes<16>;
using ParquetIntervalBytes = FixedBytes<12>;
using ParquetDecimalBytes = FixedBytes<16, true>;

}  // namespace duckdb
