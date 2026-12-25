//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_hstore.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"

namespace duckdb {

void RegisterHstoreFunctions(BuiltinFunctions &loader);

} // namespace duckdb
