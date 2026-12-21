//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-strptime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUStrptimeFunctions(BuiltinFunctions &loader);

} // namespace duckdb
