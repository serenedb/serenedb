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

template <typename T>
using logical_index_map_t = irs::containers::NodeHashMap<LogicalIndex, T>;

using logical_index_set_t = irs::containers::NodeHashSet<LogicalIndex>;

template <typename T>
using physical_index_map_t = irs::containers::NodeHashMap<PhysicalIndex, T>;

using physical_index_set_t = irs::containers::NodeHashSet<PhysicalIndex>;

} // namespace duckdb
