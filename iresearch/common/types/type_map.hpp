//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/type_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

template <typename T>
using type_map_t = irs::containers::NodeHashMap<LogicalType, T>;

using type_set_t = irs::containers::NodeHashSet<LogicalType>;

template <typename T>
using type_id_map_t = irs::containers::NodeHashMap<LogicalTypeId, T>;

using type_id_set_t = irs::containers::NodeHashSet<LogicalTypeId>;

} // namespace duckdb
