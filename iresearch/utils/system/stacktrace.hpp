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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

class StackTrace {
 public:
  static std::string GetStacktracePointers(idx_t max_depth = 120);
  static std::string ResolveStacktraceSymbols(std::string_view pointers);

  inline static std::string GetStackTrace(idx_t max_depth = 120) {
    return ResolveStacktraceSymbols(GetStacktracePointers(max_depth));
  }
};

}  // namespace duckdb
