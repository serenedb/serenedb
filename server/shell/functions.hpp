//===----------------------------------------------------------------------===//
//                         DuckDB
//
// shell_extension.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/database/engine.hpp"

namespace duckdb {

void RegisterShell(DatabaseInstance &db);

} // namespace duckdb
