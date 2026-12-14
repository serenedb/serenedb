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
	std::vector<idx_t> columns;
	std::vector<OrderModifiers> order;
	std::shared_ptr<DynamicFilterData> filter;
};

} // namespace duckdb
