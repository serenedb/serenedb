#include "iresearch/optimizer/rule/octet_length.hpp"

#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"

namespace duckdb {

EmptinessRule::EmptinessRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	auto comparison = std::make_unique<ComparisonExpressionMatcher>();
	comparison->policy = SetMatcher::Policy::UNORDERED;
	comparison->matchers.push_back(std::make_unique<ExpressionMatcher>());
	comparison->matchers.push_back(std::make_unique<ConstantExpressionMatcher>());
	root = std::move(comparison);
}

std::unique_ptr<Expression> EmptinessRule::Apply(LogicalOperator &op,
                                                 std::vector<std::reference_wrapper<Expression>> &bindings,
                                                 bool &changes_made, bool is_root) {
	const auto length = ExpressionFilter::GetLengthComparison(bindings[0].get());
	if (!length || !length->measured || !length->IsEmptiness()) {
		return nullptr;
	}
	changes_made = true;
	const auto &input = *length->function.input;
	auto empty_value =
	    input.GetReturnType() == LogicalType::BLOB ? Value::BLOB_RAW(std::string()) : Value(std::string());
	return BoundComparisonExpression::Create(length->comparison == ExpressionType::COMPARE_EQUAL
	                                             ? ExpressionType::COMPARE_EQUAL
	                                             : ExpressionType::COMPARE_NOTEQUAL,
	                                         input.Copy(),
	                                         std::make_unique<BoundConstantExpression>(std::move(empty_value)));
}

} // namespace duckdb
