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

#include "iresearch/common/constants.hpp"

namespace duckdb {

//! Compute a checksum over a buffer of size size
uint64_t Checksum(const uint8_t* buffer, size_t size);

}  // namespace duckdb
