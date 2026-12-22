//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-datetrunc.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUDateTruncFunctions(BuiltinFunctions &loader);

} // namespace duckdb
