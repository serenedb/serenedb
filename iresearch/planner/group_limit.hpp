//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/group_limit.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"

namespace duckdb {

struct GroupLimit {
	optional_idx limit;
	vector<idx_t> columns;
	vector<OrderModifiers> order;
	shared_ptr<DynamicFilterData> filter;

	bool RanksByAggregate(idx_t group_count) const {
		for (auto column : columns) {
			if (column >= group_count) {
				return true;
			}
		}
		return false;
	}
};

} // namespace duckdb
