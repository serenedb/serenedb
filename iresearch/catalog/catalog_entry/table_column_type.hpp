//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/table_column_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"

namespace duckdb {

enum class TableColumnType : uint8_t { STANDARD = 0, GENERATED_VIRTUAL = 1, REMOTE_DEFAULT = 2, GENERATED_STORED = 200 };

} // namespace duckdb
