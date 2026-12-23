#include "iresearch/planner/expression_binder/alter_binder.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/table_binding.hpp"

namespace duckdb {

AlterBinder::AlterBinder(Binder &binder, ClientContext &context, TableCatalogEntry &table,
                         std::vector<LogicalIndex> &bound_columns, LogicalType target_type)
    : ExpressionBinder(binder, context), table(table), bound_columns(bound_columns) {
	this->target_type = std::move(target_type);
}

BindResult AlterBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::WINDOW:
		return BindResult(BinderException::Unsupported(expr, "window functions are not allowed in alter statement"));
	case ExpressionClass::SUBQUERY:
		return BindResult(BinderException::Unsupported(expr, "cannot use subquery in alter statement"));
	case ExpressionClass::COLUMN_REF:
		if (IsArgumentReference(expr.Cast<ColumnRefExpression>())) {
			return ExpressionBinder::BindExpression(expr_ptr, depth);
		}
		return BindColumnReference(expr.Cast<ColumnRefExpression>());
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string AlterBinder::UnsupportedAggregateMessage() {
	return "aggregate functions are not allowed in alter statement";
}

BindResult AlterBinder::BindColumnReference(ColumnRefExpression &col_ref) {
	if (col_ref.ColumnNames().size() > 1) {
		return BindQualifiedColumnName(col_ref, table.name);
	}

	auto col_name = col_ref.ColumnNames()[0];
	auto idx = table.GetColumnIndex(col_name, true);
	if (!idx.IsValid()) {
		throw BinderException("Table does not contain column %s referenced in alter statement!",
		                      col_ref.ColumnNames()[0]);
	}
	auto &column = table.GetColumn(idx);
	if (!column.HasStorage()) {
		auto expression = table.GetColumns().SharedGeneratedExpression(column);
		return BindExpression(expression, 0, false);
	}
	bound_columns.push_back(idx);
	return BindChunkColumn(col_name, column.Type(), bound_columns.size() - 1);
}

} // namespace duckdb
