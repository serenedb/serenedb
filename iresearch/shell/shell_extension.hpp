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

void RegisterShellExtension(DatabaseInstance &db);

} // namespace duckdb
