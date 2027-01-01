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
#include "iresearch/utils/debug/fault_points.hpp"

namespace duckdb {

enum class DebugOrderVerification : uint8_t {
  //! No verification (default) - ORDER BY is evaluated normally
  NONE = 0,
  //! Replace ORDER BY x, y, ... with ORDER BY create_sort_key(x, y, ...) to
  //! verify the sort key
  //! produces the same ordering as the regular comparison
  CREATE_SORT_KEY = 1,
  //! Cast every ORDER BY expression to VARIANT (ORDER BY x::VARIANT,
  //! y::VARIANT, ...) to verify that
  //! the VARIANT comparator produces the same ordering as the regular
  //! comparison
  VARIANT = 2,
};

inline DebugOrderVerification ArmedDebugOrderVerification() {
  SDB_IF_FAILURE("verify_order_create_sort_key") {
    return DebugOrderVerification::CREATE_SORT_KEY;
  }
  SDB_IF_FAILURE("verify_order_variant") {
    return DebugOrderVerification::VARIANT;
  }
  return DebugOrderVerification::NONE;
}

}  // namespace duckdb
