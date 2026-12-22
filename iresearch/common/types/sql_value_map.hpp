//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/sql_value_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <map>
#include <type_traits>
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/table_hash.hpp"

namespace duckdb {

//! Container policies that match DuckDB comparison semantics, including NaN equality and ordering.
template <class T>
struct SQLValueHashFunction {
	size_t operator()(const T &value) const {
		if constexpr (std::is_floating_point_v<T>) {
			return irs::containers::TableHash(WordOf(value));
		} else {
			return irs::containers::TableHash(value);
		}
	}
};

template <class T>
struct SQLValueEquality {
	bool operator()(const T &left, const T &right) const {
		return Equals::Operation(left, right);
	}
};

template <class T>
struct SQLValueLessThan {
	bool operator()(const T &left, const T &right) const {
		return LessThan::Operation(left, right);
	}
};

template <class KEY, class VALUE>
using sql_value_map_t = irs::containers::NodeHashMap<KEY, VALUE, SQLValueHashFunction<KEY>, SQLValueEquality<KEY>>;

template <class KEY, class VALUE>
using sql_value_ordered_map_t = std::map<KEY, VALUE, SQLValueLessThan<KEY>>;

} // namespace duckdb
