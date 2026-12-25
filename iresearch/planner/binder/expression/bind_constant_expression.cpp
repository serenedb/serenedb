#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindExpression(ConstantExpression &expr, idx_t depth) {
	return BindResult(std::make_unique<BoundConstantExpression>(expr.GetLiteral().ToValue()));
}

} // namespace duckdb
