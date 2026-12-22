//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/checksum.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/constants.hpp"

namespace duckdb {

//! Compute a checksum over a buffer of size size
uint64_t Checksum(const uint8_t *buffer, size_t size);

} // namespace duckdb
