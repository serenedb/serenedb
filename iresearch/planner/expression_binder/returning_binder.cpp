#include "iresearch/planner/expression_binder/returning_binder.hpp"

#include "iresearch/planner/expression/bound_default_expression.hpp"

namespace duckdb {

ReturningBinder::ReturningBinder(Binder &binder, ClientContext &context) : ExpressionBinder(binder, context) {
}

BindResult ReturningBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                             ERR_MSG("SUBQUERY is not supported in returning statements"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::BOUND_SUBQUERY:
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                             ERR_MSG("BOUND SUBQUERY is not supported in returning statements"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	case ExpressionClass::COLUMN_REF:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

} // namespace duckdb
