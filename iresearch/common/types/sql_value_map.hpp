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

#include <map>

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

//! Container policies that match DuckDB comparison semantics, including NaN
//! equality and ordering.
template<typename T>
struct SQLValueHashFunction {
  hash_t operator()(const T& value) const { return duckdb::Hash(value); }
};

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
  irs::containers::NodeHashMap<KEY, VALUE, SQLValueHashFunction<KEY>,
                               SQLValueEquality<KEY>>;

template<typename KEY, typename VALUE>
using sql_value_ordered_map_t = std::map<KEY, VALUE, SQLValueLessThan<KEY>>;

}  // namespace duckdb
