//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_hstore.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/built_in_functions.hpp"

namespace duckdb {

void RegisterHstoreFunctions(BuiltinFunctions &loader);

} // namespace duckdb
