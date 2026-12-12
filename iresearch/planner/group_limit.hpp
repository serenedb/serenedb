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
	void AddColumn(idx_t column, OrderType order_type, OrderByNullType null_type) {
		if (std::find(columns.begin(), columns.end(), column) == columns.end()) {
			columns.push_back(column);
			order.emplace_back(order_type, null_type);
		}
	}
};

} // namespace duckdb
