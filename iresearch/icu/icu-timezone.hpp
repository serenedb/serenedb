//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-timezone.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUTimeZoneFunctions(BuiltinFunctions &loader);

} // namespace duckdb
