//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// table_function/arrow_kv_metadata.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/built_in_functions.hpp"

namespace duckdb {
namespace ext_arrow {

void RegisterArrowKvMetadata(BuiltinFunctions &loader);

} // namespace ext_arrow
} // namespace duckdb
