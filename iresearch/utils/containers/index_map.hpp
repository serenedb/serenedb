//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/index_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct LogicalIndexHashFunction {
	uint64_t operator()(const LogicalIndex &index) const {
		return std::hash<idx_t>()(index.index);
	}
};

struct PhysicalIndexHashFunction {
	uint64_t operator()(const PhysicalIndex &index) const {
		return std::hash<idx_t>()(index.index);
	}
};

template <typename T>
using logical_index_map_t = irs::containers::NodeHashMap<LogicalIndex, T, LogicalIndexHashFunction>;

using logical_index_set_t = irs::containers::NodeHashSet<LogicalIndex, LogicalIndexHashFunction>;

template <typename T>
using physical_index_map_t = irs::containers::NodeHashMap<PhysicalIndex, T, PhysicalIndexHashFunction>;

using physical_index_set_t = irs::containers::NodeHashSet<PhysicalIndex, PhysicalIndexHashFunction>;

} // namespace duckdb
