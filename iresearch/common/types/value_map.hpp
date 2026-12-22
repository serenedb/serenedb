//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/value_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/common/types/value.hpp"

#include <absl/algorithm/container.h>
#include <vector>

namespace duckdb {

struct ValueEquality {
	bool operator()(const Value &a, const Value &b) const {
		return a.type() == b.type() && Value::NotDistinctFrom(a, b);
	}
	bool operator()(const std::vector<Value> &a, const std::vector<Value> &b) const {
		return absl::c_equal(a, b, *this);
	}
};

template <typename T>
using value_map_t = irs::containers::NodeHashMap<Value, T, absl::Hash<Value>, ValueEquality>;

using value_set_t = irs::containers::NodeHashSet<Value, absl::Hash<Value>, ValueEquality>;

template <typename T>
using vector_of_value_map_t =
    irs::containers::NodeHashMap<std::vector<Value>, T, absl::Hash<std::vector<Value>>, ValueEquality>;

} // namespace duckdb
