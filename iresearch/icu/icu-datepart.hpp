//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-datepart.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUDatePartFunctions(BuiltinFunctions &loader);

} // namespace duckdb
