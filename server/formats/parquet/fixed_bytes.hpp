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

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

template<idx_t SIZE>
struct FixedBytes {
  data_t bytes[SIZE];
};

using ParquetUUIDBytes = FixedBytes<16>;
using ParquetIntervalBytes = FixedBytes<12>;
using ParquetDecimalBytes = FixedBytes<16>;

}  // namespace duckdb
