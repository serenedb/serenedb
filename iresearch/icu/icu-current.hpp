//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-current.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUCurrentFunctions(BuiltinFunctions &loader);

} // namespace duckdb
