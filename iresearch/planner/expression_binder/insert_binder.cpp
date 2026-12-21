#include "iresearch/planner/expression_binder/insert_binder.hpp"

#include "iresearch/planner/expression/bound_default_expression.hpp"

namespace duckdb {

InsertBinder::InsertBinder(Binder &binder, ClientContext &context) : ExpressionBinder(binder, context) {
}

BindResult InsertBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::DEFAULT:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("DEFAULT is not allowed here!"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::WINDOW:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_WINDOWING_ERROR),
		                             ERR_MSG("INSERT statement cannot contain window functions!"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string InsertBinder::UnsupportedAggregateMessage() {
	return "INSERT statement cannot contain aggregates!";
}

} // namespace duckdb
