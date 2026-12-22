//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_hstore.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/database/engine.hpp"

namespace duckdb {

void RegisterHstoreFunctions(BuiltinFunctions &loader);

} // namespace duckdb
