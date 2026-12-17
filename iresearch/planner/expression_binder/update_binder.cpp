#include "iresearch/planner/expression_binder/update_binder.hpp"

namespace duckdb {

UpdateBinder::UpdateBinder(Binder &binder, ClientContext &context) : ExpressionBinder(binder, context) {
}

BindResult UpdateBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::WINDOW:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_WINDOWING_ERROR),
		                             ERR_MSG("window functions are not allowed in UPDATE"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

std::string UpdateBinder::UnsupportedAggregateMessage() {
	return "aggregate functions are not allowed in UPDATE";
}

} // namespace duckdb
