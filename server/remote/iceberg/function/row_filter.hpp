#pragma once

#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/set.hpp"

namespace duckdb {

struct IcebergRowFilter {
	//! NOTE: Replace SQL transport with a versioned, typed expression using Iceberg field IDs.
	//! SQL replay rebinds names, casts and functions and can change meaning with session settings or engine versions.
	//! A typed format would preserve literal types and field identity without depending on SQL rebinding.
	static std::unique_ptr<Expression> Bind(ClientContext &context, const std::string &sql, const LogicalType &schema);
	static TableFilterSet TableFilters(ClientContext &context, const Expression &expression,
	                                   const std::vector<ColumnIndex> &columns, bool &always_false);
};

} // namespace duckdb
