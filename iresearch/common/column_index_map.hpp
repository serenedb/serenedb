#pragma once

#include "iresearch/common/column_index.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

template <class T>
using column_index_map = irs::containers::NodeHashMap<ColumnIndex, T>;

using column_index_set = irs::containers::NodeHashSet<ColumnIndex>;

} // namespace duckdb
