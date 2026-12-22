//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/check_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/parser/column_definition.hpp"
#include "server/planner/expression_binder.hpp"
#include "iresearch/utils/containers/index_map.hpp"
#include "server/parser/column_list.hpp"

namespace duckdb {
//! The CHECK binder is responsible for binding an expression within a CHECK constraint
class CheckBinder : public ExpressionBinder {
public:
	CheckBinder(Binder &binder, ClientContext &context, Identifier table, const ColumnList &columns,
	            physical_index_set_t &bound_columns);

	Identifier table;
	const ColumnList &columns;
	physical_index_set_t &bound_columns;

protected:
	BindResult BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
	                          bool root_expression = false) override;

	BindResult BindCheckColumn(ColumnRefExpression &expr);

	std::string UnsupportedAggregateMessage() override;
};

} // namespace duckdb
