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

#include "iresearch/utils/system/memory_safety.hpp"

#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

void ThrowOptionalPointerNotSet() {
  throw InternalException(
    "Attempting to dereference an optional pointer that is not set");
}

}  // namespace duckdb
