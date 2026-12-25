#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

ConstantBinder::ConstantBinder(Binder &binder, ClientContext &context, std::string clause)
    : ExpressionBinder(binder, context), clause(std::move(clause)) {
}

BindResult ConstantBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &colref = expr.Cast<ColumnRefExpression>();
		if (IsArgumentReference(colref)) {
			return ExpressionBinder::BindExpression(expr_ptr, depth, root_expression);
		}
		if (!colref.IsQualified()) {
			auto value_function = GetSQLValueFunction(colref.GetColumnName());
			if (value_function) {
				expr_ptr = std::move(value_function);
				return BindExpression(expr_ptr, depth, root_expression);
			}
		}
		throw BinderException::Unsupported(expr, absl::StrCat(clause, " cannot contain column names"));
	}
	case ExpressionClass::SUBQUERY:
		throw BinderException(absl::StrCat(clause, " cannot contain subqueries"));
	case ExpressionClass::DEFAULT:
		return BindUnsupportedExpression(expr, depth, absl::StrCat(clause, " cannot contain DEFAULT clause"));
	case ExpressionClass::WINDOW:
		return BindUnsupportedExpression(expr, depth, absl::StrCat(clause, " cannot contain window functions!"));
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string ConstantBinder::UnsupportedAggregateMessage() {
	return absl::StrCat(clause, " cannot contain aggregates!");
}

} // namespace duckdb
