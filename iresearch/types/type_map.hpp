////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

template<typename T>
using type_map_t = irs::containers::FlatHashMap<LogicalType, T>;

using type_set_t = irs::containers::FlatHashSet<LogicalType>;

template<typename T>
using type_id_map_t = irs::containers::FlatHashMap<LogicalTypeId, T>;

using type_id_set_t = irs::containers::FlatHashSet<LogicalTypeId>;

}  // namespace duckdb
