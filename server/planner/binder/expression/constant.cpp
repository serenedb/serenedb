#include "server/parser/expression/constant.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindExpression(ConstantExpression &expr, idx_t depth) {
	return BindResult(std::make_unique<BoundConstantExpression>(expr.GetLiteral().ToValue()));
}

} // namespace duckdb
