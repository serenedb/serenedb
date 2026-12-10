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

#include <absl/algorithm/container.h>

namespace duckdb {

struct GroupLimit {
	optional_idx limit;
	vector<idx_t> columns;
	vector<OrderModifiers> order;
	shared_ptr<DynamicFilterData> filter;
};

inline optional_idx GroupLimitFilterColumn(const GroupLimit &group_limit) {
	if (!group_limit.filter) {
		return optional_idx();
	}
	return optional_idx(group_limit.columns.empty() ? 0 : group_limit.columns[0]);
}

inline vector<idx_t> GroupLimitColumns(idx_t group_count, const GroupLimit &group_limit) {
	auto result = group_limit.columns;
	for (idx_t column = 0; column < group_count; column++) {
		if (absl::c_find(result, column) == result.end()) {
			result.push_back(column);
		}
	}
	return result;
}

inline vector<OrderModifiers> GroupLimitOrder(idx_t column_count, const GroupLimit &group_limit) {
	auto result = group_limit.order;
	while (result.size() < column_count) {
		result.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST);
	}
	return result;
}

} // namespace duckdb
