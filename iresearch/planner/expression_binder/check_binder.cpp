#include "iresearch/planner/expression_binder/check_binder.hpp"

#include "iresearch/planner/table_binding.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

CheckBinder::CheckBinder(Binder &binder, ClientContext &context, Identifier table_p, const ColumnList &columns,
                         physical_index_set_t &bound_columns)
    : ExpressionBinder(binder, context), table(std::move(table_p)), columns(columns), bound_columns(bound_columns) {
	target_type = LogicalType::INTEGER;
}

BindResult CheckBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::WINDOW:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_WINDOWING_ERROR),
		                             ERR_MSG("window functions are not allowed in check constraints"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::SUBQUERY:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                             ERR_MSG("cannot use subquery in check constraint"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::COLUMN_REF:
		if (IsArgumentReference(expr.Cast<ColumnRefExpression>())) {
			return ExpressionBinder::BindExpression(expr_ptr, depth);
		}
		return BindCheckColumn(expr.Cast<ColumnRefExpression>());
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string CheckBinder::UnsupportedAggregateMessage() {
	return "aggregate functions are not allowed in check constraints";
}

BindResult ExpressionBinder::BindQualifiedColumnName(ColumnRefExpression &colref, const Identifier &table_name) {
	idx_t struct_start = 0;
	if (colref.ColumnNames()[0] == table_name) {
		struct_start++;
	}
	std::unique_ptr<ParsedExpression> result = std::make_unique<ColumnRefExpression>(colref.ColumnNames().back());
	for (idx_t i = struct_start; i + 1 < colref.ColumnNames().size(); i++) {
		result = CreateStructExtract(std::move(result), colref.ColumnNames()[i]);
	}
	return BindExpression(result, 0);
}

BindResult CheckBinder::BindCheckColumn(ColumnRefExpression &colref) {
	if (colref.ColumnNames().size() > 1) {
		return BindQualifiedColumnName(colref, table);
	}
	if (!columns.ColumnExists(colref.ColumnNames()[0])) {
		virtual_column_map_t system_columns;
		TableCatalogEntry::AddPostgresSystemColumns(system_columns);
		if (absl::c_any_of(system_columns,
		                   [&](const auto &entry) { return entry.second.name == colref.ColumnNames()[0]; })) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
			                ERR_MSG("system column ", SQLQuotedIdentifier::ToString(colref.ColumnNames()[0]),
			                        " reference in check constraint is invalid"),
			                CURSOR_POS(colref.GetQueryLocation()));
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
		                ERR_MSG("Table does not contain column ", SQLQuotedIdentifier::ToString(colref.ColumnNames()[0]),
		                        " referenced in check constraint!"),
		                CURSOR_POS(colref.GetQueryLocation()));
	}
	auto &col = columns.GetColumn(colref.ColumnNames()[0]);
	if (col.Generated()) {
		auto bound_expression = columns.SharedGeneratedExpression(col);
		return BindExpression(bound_expression, 0, false);
	}
	bound_columns.insert(col.Physical());
	D_ASSERT(col.StorageOid() != DConstants::INVALID_INDEX);
	return BindChunkColumn(col.Name(), col.Type(), col.StorageOid());
}

} // namespace duckdb
