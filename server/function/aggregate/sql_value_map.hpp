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

#include <absl/hash/hash.h>

#include <map>
#include <type_traits>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {

//! Container policies that match DuckDB comparison semantics, including NaN
//! equality and ordering.
template<typename T>
struct SQLValueEquality {
  bool operator()(const T& left, const T& right) const {
    return Equals::Operation(left, right);
  }
};

template<typename T>
struct SQLValueLessThan {
  bool operator()(const T& left, const T& right) const {
    return LessThan::Operation(left, right);
  }
};

template<typename KEY, typename VALUE>
using sql_value_map_t =
  irs::containers::FlatHashMap<KEY, VALUE, absl::Hash<KEY>,
                               SQLValueEquality<KEY>>;

template<typename KEY, typename VALUE>
using sql_value_ordered_map_t = std::map<KEY, VALUE, SQLValueLessThan<KEY>>;

template<typename MAP, typename KEY>
IRS_FORCE_INLINE auto& GetOrCreate(MAP& map, const KEY& key,
                                   ArenaAllocator& arena) {
  if constexpr (std::is_same_v<KEY, string_t>) {
    return map.GetOrCreate(key, arena);
  } else {
    return map[key];
  }
}

}  // namespace duckdb
