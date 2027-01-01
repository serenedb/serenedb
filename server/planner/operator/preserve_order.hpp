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

enum class PreserveOrderType : uint8_t {
  AUTOMATIC = 0,
  PRESERVE_ORDER = 1,
  DONT_PRESERVE_ORDER = 2,
};

}  // namespace duckdb
