//===----------------------------------------------------------------------===//
//                         DuckDB
//
// icu-timebucket.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

void RegisterICUTimeBucketFunctions(BuiltinFunctions &loader);

} // namespace duckdb
