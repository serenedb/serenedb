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

#include "iresearch/types/hash.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

struct LogicalTypeHashFunction {
  uint64_t operator()(const LogicalType& type) const {
    return (uint64_t)type.Hash();
  }
};

template<typename T>
using type_map_t =
  irs::containers::FlatHashMap<LogicalType, T, LogicalTypeHashFunction>;

using type_set_t =
  irs::containers::FlatHashSet<LogicalType, LogicalTypeHashFunction>;

struct LogicalTypeIdHashFunction {
  uint64_t operator()(const LogicalTypeId& type_id) const {
    return duckdb::Hash<uint8_t>((uint8_t)type_id);
  }
};

template<typename T>
using type_id_map_t =
  irs::containers::FlatHashMap<LogicalTypeId, T, LogicalTypeIdHashFunction>;

using type_id_set_t =
  irs::containers::FlatHashSet<LogicalTypeId, LogicalTypeIdHashFunction>;

}  // namespace duckdb
