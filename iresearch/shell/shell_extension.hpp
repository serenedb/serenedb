//===----------------------------------------------------------------------===//
//                         DuckDB
//
// shell_extension.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"

namespace duckdb {

void RegisterShell(DatabaseInstance &db);

} // namespace duckdb
