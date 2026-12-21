//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/alter_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/column_definition.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {
class TableCatalogEntry;

//! The AlterBinder binds expressions in ALTER statements.
class AlterBinder : public ExpressionBinder {
public:
	AlterBinder(Binder &binder, ClientContext &context, TableCatalogEntry &table, std::vector<LogicalIndex> &bound_columns,
	            LogicalType target_type);

protected:
	BindResult BindColumnReference(ColumnRefExpression &expr);
	BindResult BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
	                          bool root_expression = false) override;

	std::string UnsupportedAggregateMessage() override;

private:
	TableCatalogEntry &table;
	std::vector<LogicalIndex> &bound_columns;
};

} // namespace duckdb
