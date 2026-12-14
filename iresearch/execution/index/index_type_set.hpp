//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/index_type_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/index/index_type.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/optional_ptr.hpp"

namespace duckdb {

class IndexTypeSet {
	mutex lock;
	identifier_tree_t<IndexType> functions;

public:
	IndexTypeSet();
	DUCKDB_API optional_ptr<IndexType> FindByName(const string &name);
	DUCKDB_API void RegisterIndexType(const IndexType &index_type);
};

} // namespace duckdb
