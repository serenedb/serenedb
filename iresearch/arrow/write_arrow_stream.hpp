//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// write_arrow_stream.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "iresearch/function/copy_function.hpp"
#include "iresearch/function/built_in_functions.hpp"

namespace duckdb {
namespace ext_arrow {

void RegisterArrowStreamCopyFunction(BuiltinFunctions &loader);

} // namespace ext_arrow
} // namespace duckdb
