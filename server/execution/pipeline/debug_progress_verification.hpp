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

enum class DebugProgressVerification : uint8_t {
  //! No verification (default)
  NONE = 0,
  //! Violations are written to the log (log type "ProgressVerification")
  LOG = 1,
  //! Violations that are not ignored fail the query
  ERROR = 2,
};

}  // namespace duckdb
