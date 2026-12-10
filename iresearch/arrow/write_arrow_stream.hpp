//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// write_arrow_stream.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "iresearch/function/copy_function.hpp"
#include "iresearch/main/extension/extension_loader.hpp"

namespace duckdb {
namespace ext_arrow {

void RegisterArrowStreamCopyFunction(ExtensionLoader &loader);

} // namespace ext_arrow
} // namespace duckdb
