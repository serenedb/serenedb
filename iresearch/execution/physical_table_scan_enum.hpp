//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/physical_table_scan_enum.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stdint.h>

namespace duckdb {

enum class PhysicalTableScanExecutionStrategy : uint8_t { DEFAULT, SYNCHRONOUS };

} // namespace duckdb
