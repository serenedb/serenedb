//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// table_function/read_arrow.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/table_function.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"

namespace duckdb {
namespace ext_arrow {

TableFunction ReadArrowStreamFunction();

void RegisterReadArrowStream(ExtensionLoader &loader);

} // namespace ext_arrow
} // namespace duckdb
