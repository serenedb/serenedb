//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// table_function/arrow_kv_metadata.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/extension/extension_loader.hpp"

namespace duckdb {
namespace ext_arrow {

void RegisterArrowKvMetadata(ExtensionLoader &loader);

} // namespace ext_arrow
} // namespace duckdb
