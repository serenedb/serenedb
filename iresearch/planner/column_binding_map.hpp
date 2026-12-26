////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/types/hash.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct ColumnBindingHashFunction {
  uint64_t operator()(const ColumnBinding& a) const {
    return CombineHash(Hash(a.table_index), Hash(a.column_index));
  }
};

template<typename T>
using column_binding_map_t =
  irs::containers::NodeHashMap<ColumnBinding, T, ColumnBindingHashFunction>;

using column_binding_set_t =
  irs::containers::NodeHashSet<ColumnBinding, ColumnBindingHashFunction>;

}  // namespace duckdb
