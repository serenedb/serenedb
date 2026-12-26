//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-datesub.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUDateSubFunctions(BuiltinFunctions &loader);

} // namespace duckdb
