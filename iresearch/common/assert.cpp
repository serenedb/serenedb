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

#include "iresearch/common/assert.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

void DuckDBAssertInternal(const char* condition_name, const char* file,
                          int linenr) {
  throw InternalException("Assertion triggered in file \"%s\" on line %d: %s",
                          file, linenr, condition_name);
}

}  // namespace duckdb
