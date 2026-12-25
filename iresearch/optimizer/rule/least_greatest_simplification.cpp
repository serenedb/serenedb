#include "iresearch/optimizer/rule/least_greatest_simplification.hpp"

#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

LeastGreatestSimplificationRule::LeastGreatestSimplificationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	auto function = std::make_unique<FunctionExpressionMatcher>();
	static const case_insensitive_set_view_t functions {"least", "greatest"};
	function->function = std::make_unique<ManyFunctionMatcher>(&functions);
	function->matchers.push_back(std::make_unique<ExpressionMatcher>());
	function->matchers.push_back(std::make_unique<ExpressionMatcher>());
	function->policy = SetMatcher::Policy::ORDERED;
	root = std::move(function);
}

std::unique_ptr<Expression> LeastGreatestSimplificationRule::Apply(LogicalOperator &op,
                                                              std::vector<std::reference_wrapper<Expression>> &bindings,
                                                              bool &changes_made, bool is_root) {
	auto &root = bindings[0].get().Cast<BoundFunctionExpression>();
	auto &children = root.GetChildrenMutable();
	D_ASSERT(children.size() == 2);
	if (children[0]->IsVolatile() || !children[0]->Equals(*children[1])) {
		return nullptr;
	}
	return Expression::PreserveReturnType(root.GetReturnType(), std::move(children[0]));
}

} // namespace duckdb
