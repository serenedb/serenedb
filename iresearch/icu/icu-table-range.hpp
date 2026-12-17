//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-table-range.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUTableRangeFunctions(BuiltinFunctions &loader);

} // namespace duckdb
