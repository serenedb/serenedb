//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_filter_pushdown.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/filter/set.hpp"

namespace duckdb {

class PostgresFilterPushdown {
public:
	static bool CanPushExpressionDown(ClientContext &, const LogicalGet &, Expression &expr);

	static TableFilterPushdown SupportsPushdownFilter(FunctionData &bind_data, idx_t column_id, TableFilter &filter);

	static std::string TransformFilters(const std::vector<column_t> &column_ids, optional_ptr<TableFilterSet> filters,
	                               const std::vector<std::string> &names);

private:
	// TODO
	// static string TransformCTIDLiteral(const Value &val);
};

} // namespace duckdb
