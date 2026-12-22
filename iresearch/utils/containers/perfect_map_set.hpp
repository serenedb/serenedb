//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/perfect_map_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct PerfectHash {
	std::size_t operator()(const idx_t &h) const {
		return h;
	}
};

struct PerfectEquality {
	bool operator()(const idx_t &a, const idx_t &b) const {
		return a == b;
	}
};

template <typename T>
using perfect_map_t = irs::containers::NodeHashMap<idx_t, T, PerfectHash, PerfectEquality>;

using perfect_set_t = irs::containers::NodeHashSet<idx_t, PerfectHash, PerfectEquality>;

} // namespace duckdb
