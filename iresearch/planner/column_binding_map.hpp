//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/column_binding_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/planner/column_binding.hpp"

namespace duckdb {

template <typename T>
using column_binding_map_t = irs::containers::NodeHashMap<ColumnBinding, T>;

using column_binding_set_t = irs::containers::NodeHashSet<ColumnBinding>;

} // namespace duckdb
