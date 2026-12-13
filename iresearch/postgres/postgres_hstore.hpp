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

void RegisterHstoreFunctions(ExtensionLoader &loader);

} // namespace duckdb
