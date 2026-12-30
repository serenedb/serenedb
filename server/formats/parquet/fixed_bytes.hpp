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

template<idx_t SIZE>
struct FixedBytes {
  data_t bytes[SIZE];

  friend bool operator<(const FixedBytes& lhs, const FixedBytes& rhs) {
    return memcmp(lhs.bytes, rhs.bytes, SIZE) < 0;
  }
};

using ParquetUUIDBytes = FixedBytes<16>;
using ParquetIntervalBytes = FixedBytes<12>;

}  // namespace duckdb
