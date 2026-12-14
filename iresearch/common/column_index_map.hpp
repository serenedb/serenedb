#pragma once

#include "iresearch/common/column_index.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include <queue>

namespace duckdb {

struct ColumnIndexHashFunction {
	uint64_t operator()(const ColumnIndex &index) const {
		auto index_hasher = std::hash<idx_t>();
		auto field_hasher = std::hash<std::string>();
		std::queue<std::reference_wrapper<const ColumnIndex>> to_hash;

		hash_t result = 0;
		to_hash.push(std::ref(index));
		while (!to_hash.empty()) {
			auto &current = to_hash.front();
			auto &children = current.get().GetChildIndexes();
			for (auto &child : children) {
				to_hash.push(child);
			}

			if (current.get().HasPrimaryIndex()) {
				result ^= index_hasher(current.get().GetPrimaryIndex());
			} else {
				result ^= field_hasher(current.get().GetFieldName());
			}
			to_hash.pop();
		}
		return result;
	}
};

struct ColumnIndexEquality {
	bool operator()(const ColumnIndex &a, const ColumnIndex &b) const {
		return a == b;
	}
};

template <class T>
using column_index_map = irs::containers::NodeHashMap<ColumnIndex, T, ColumnIndexHashFunction, ColumnIndexEquality>;

using column_index_set = irs::containers::NodeHashSet<ColumnIndex, ColumnIndexHashFunction, ColumnIndexEquality>;

} // namespace duckdb
