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

#pragma once

#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/table_function.hpp"

namespace duckdb {

struct SummaryTableFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

}  // namespace duckdb
