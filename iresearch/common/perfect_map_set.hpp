//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/perfect_map_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

template <typename T>
using perfect_map_t = irs::containers::NodeHashMap<idx_t, T>;

using perfect_set_t = irs::containers::NodeHashSet<idx_t>;

} // namespace duckdb
