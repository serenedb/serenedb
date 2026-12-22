#include "server/parser/expression_depth_check.hpp"

#include "server/parser/expression/subquery.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/statement/select.hpp"

namespace duckdb {

void ExpressionDepthCheck::Verify(ParsedExpression &expr, idx_t depth) {
	deepest = MaxValue(deepest, depth);
	ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { Verify(child, depth + 1); });
	if (expr.GetExpressionClass() != ExpressionClass::SUBQUERY) {
		return;
	}
	auto &subquery = expr.Cast<SubqueryExpression>().SubqueryMutable();
	D_ASSERT(subquery && subquery->node);
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    *subquery->node, [&](std::unique_ptr<ParsedExpression> &child) { Verify(*child, depth + 1); });
}

} // namespace duckdb
