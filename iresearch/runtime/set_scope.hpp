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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class SetScope : uint8_t {
  AUTOMATIC = 0,
  LOCAL = 1, /* unused */
  SESSION = 2,
  GLOBAL = 3,
  VARIABLE = 4,
};

}  // namespace duckdb
