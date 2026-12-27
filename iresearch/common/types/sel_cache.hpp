//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/sel_cache.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types/vector_buffer.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

//! Selection vector cache used for caching vector slices
struct SelCache {
	irs::containers::NodeHashMap<sel_t *, std::shared_ptr<VectorBuffer>> cache;
};

} // namespace duckdb
