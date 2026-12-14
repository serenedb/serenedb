//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/index_type_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/index/index_type.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/case_insensitive_map.hpp"
#include <string>
#include "iresearch/common/optional_ptr.hpp"

namespace duckdb {

class IndexTypeSet {
	absl::Mutex lock;
	identifier_tree_t<IndexType> functions;

public:
	IndexTypeSet();
	DUCKDB_API optional_ptr<IndexType> FindByName(const std::string &name);
	DUCKDB_API void RegisterIndexType(const IndexType &index_type);
};

} // namespace duckdb
