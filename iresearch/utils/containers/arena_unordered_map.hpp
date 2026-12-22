//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/arena_containers/arena_unordered_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/memory/arena_stl_allocator.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include <utility>

namespace duckdb {

template <class KEY, class VALUE, class HASH = std::hash<KEY>, class PRED = std::equal_to<KEY>>
using arena_unordered_map = irs::containers::NodeHashMap<KEY, VALUE, HASH, PRED, arena_stl_allocator<std::pair<const KEY, VALUE>>>;

} // namespace duckdb
