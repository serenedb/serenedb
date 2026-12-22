#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

ConstantBinder::ConstantBinder(Binder &binder, ClientContext &context, std::string clause, int column_reference_code,
                               int subquery_code)
    : ExpressionBinder(binder, context), clause(std::move(clause)), column_reference_code(column_reference_code),
      subquery_code(subquery_code) {
}

BindResult ConstantBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &colref = expr.Cast<ColumnRefExpression>();
		if (!colref.IsQualified()) {
			auto value_function = GetSQLValueFunction(colref.GetColumnName());
			if (value_function) {
				expr_ptr = std::move(value_function);
				return BindExpression(expr_ptr, depth, root_expression);
			}
		}
		THROW_SQL_ERROR(ERR_CODE(column_reference_code), ERR_MSG(clause, " cannot contain column names"),
		                CURSOR_POS(expr.GetQueryLocation()));
	}
	case ExpressionClass::SUBQUERY:
		THROW_SQL_ERROR(ERR_CODE(subquery_code), ERR_MSG(clause, " cannot contain subqueries"),
		                CURSOR_POS(expr.GetQueryLocation()));
	case ExpressionClass::DEFAULT:
		return BindUnsupportedExpression(expr, depth, ERRCODE_SYNTAX_ERROR,
		                                 absl::StrCat(clause, " cannot contain DEFAULT clause"));
	case ExpressionClass::WINDOW:
		return BindUnsupportedExpression(expr, depth, ERRCODE_WINDOWING_ERROR,
		                                 absl::StrCat(clause, " cannot contain window functions!"));
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string ConstantBinder::UnsupportedAggregateMessage() {
	return absl::StrCat(clause, " cannot contain aggregates!");
}

} // namespace duckdb
