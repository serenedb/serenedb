//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-makedate.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUMakeDateFunctions(BuiltinFunctions &loader);

} // namespace duckdb
