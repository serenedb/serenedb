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

enum class ArrowTypeInfoType : uint8_t {
  LIST,
  STRUCT,
  DATE_TIME,
  STRING,
  ARRAY,
  DECIMAL,
};

}  // namespace duckdb
