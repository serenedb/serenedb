//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/string_map_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

template <typename T>
using string_map_t = irs::containers::NodeHashMap<string_t, T>;

using string_set_t = irs::containers::NodeHashSet<string_t>;

} // namespace duckdb
