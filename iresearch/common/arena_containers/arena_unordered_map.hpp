//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/arena_containers/arena_unordered_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/arena_stl_allocator.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include <functional>
#include <utility>

#include <absl/hash/hash.h>

namespace duckdb {

template <typename KEY, typename VALUE>
using arena_unordered_map = irs::containers::NodeHashMap<KEY, VALUE, absl::Hash<KEY>, std::equal_to<KEY>,
                                                         arena_stl_allocator<std::pair<const KEY, VALUE>>>;

} // namespace duckdb
