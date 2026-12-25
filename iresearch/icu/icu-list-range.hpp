//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-list-range.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUListRangeFunctions(BuiltinFunctions &loader);

} // namespace duckdb
