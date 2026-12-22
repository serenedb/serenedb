//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/table_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/typed_index.hpp"

namespace duckdb {

struct TableIndex : public TypedIndex<TableIndex> {
	using TypedIndex::TypedIndex;
};

} // namespace duckdb
