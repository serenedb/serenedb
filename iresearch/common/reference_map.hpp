//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/reference_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

#include <absl/hash/hash.h>

namespace duckdb {
class Expression;

template <class T>
struct ReferenceHashFunction {
	uint64_t operator()(const std::reference_wrapper<T> &ref) const {
		return absl::TableHash(&ref.get());
	}
};

template <class T>
struct ReferenceEquality {
	bool operator()(const std::reference_wrapper<T> &a, const std::reference_wrapper<T> &b) const {
		return &a.get() == &b.get();
	}
};

template <typename T, typename TGT>
using reference_map_t = irs::containers::NodeHashMap<std::reference_wrapper<T>, TGT, ReferenceHashFunction<T>, ReferenceEquality<T>>;

template <typename T>
using reference_set_t = irs::containers::NodeHashSet<std::reference_wrapper<T>, ReferenceHashFunction<T>, ReferenceEquality<T>>;

} // namespace duckdb
