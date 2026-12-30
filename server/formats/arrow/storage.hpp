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

#include <cstdint>

namespace duckdb {

//! What the format of a field doesn't say about the values of an extension
enum class ArrowStorage : uint8_t {
  PLAIN,
  //! A BOOLEAN takes a byte instead of a bit
  BOOLEAN_BYTES,
  //! The value of a VARIANT comes before its metadata
  VALUE_FIRST,
};

}  // namespace duckdb
