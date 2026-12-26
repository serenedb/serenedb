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

#include "iresearch/common/memory_safety.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

void ThrowOptionalPointerNotSet() {
  throw InternalException(
    "Attempting to dereference an optional pointer that is not set");
}

}  // namespace duckdb
