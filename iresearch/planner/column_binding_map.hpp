//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/column_binding_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/planner/column_binding.hpp"

#include <vector>

namespace duckdb {

struct ColumnBindingHashFunction {
	uint64_t operator()(const ColumnBinding &a) const {
		return CombineHash(Hash(a.table_index), Hash(a.column_index));
	}
};

struct ColumnBindingEquality {
	bool operator()(const ColumnBinding &a, const ColumnBinding &b) const {
		return a == b;
	}
};

template <typename T>
using column_binding_map_t = irs::containers::NodeHashMap<ColumnBinding, T, ColumnBindingHashFunction, ColumnBindingEquality>;

using column_binding_set_t = irs::containers::NodeHashSet<ColumnBinding, ColumnBindingHashFunction, ColumnBindingEquality>;

class ColumnPositions {
public:
	explicit ColumnPositions(const std::vector<ColumnBinding> &bindings) {
		positions.reserve(bindings.size());
		for (idx_t i = 0; i < bindings.size(); i++) {
			positions.emplace(bindings[i], i);
		}
	}

	optional_idx Find(const ColumnBinding &binding) const {
		const auto entry = positions.find(binding);
		return entry == positions.end() ? optional_idx() : optional_idx(entry->second);
	}

private:
	irs::containers::FlatHashMap<ColumnBinding, idx_t, ColumnBindingHashFunction, ColumnBindingEquality> positions;
};

} // namespace duckdb
