//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// table_function/read_arrow.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/table_function.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"

namespace duckdb {
namespace ext_arrow {

TableFunction ReadArrowStreamFunction();

void RegisterReadArrowStream(BuiltinFunctions &loader);

} // namespace ext_arrow
} // namespace duckdb
