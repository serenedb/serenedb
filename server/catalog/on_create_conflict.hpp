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

enum class OnCreateConflict : uint8_t {
  ERROR_ON_CONFLICT,
  IGNORE_ON_CONFLICT,
  REPLACE_ON_CONFLICT,
};

}  // namespace duckdb
