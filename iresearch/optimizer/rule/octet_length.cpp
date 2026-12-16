#include "iresearch/optimizer/rule/octet_length.hpp"

#include <optional>

#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"

namespace duckdb {

namespace {

std::optional<bool> EmptinessOf(ExpressionType comparison_type, int64_t value) {
	const bool zero = value == 0;
	const bool one = value == 1;
	if ((comparison_type == ExpressionType::COMPARE_EQUAL && zero) ||
	    (comparison_type == ExpressionType::COMPARE_LESSTHANOREQUALTO && zero) ||
	    (comparison_type == ExpressionType::COMPARE_LESSTHAN && one)) {
		return true;
	}
	if ((comparison_type == ExpressionType::COMPARE_NOTEQUAL && zero) ||
	    (comparison_type == ExpressionType::COMPARE_GREATERTHAN && zero) ||
	    (comparison_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO && one)) {
		return false;
	}
	return std::nullopt;
}

} // namespace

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
	if (!length) {
		return nullptr;
	}
	const auto empty = EmptinessOf(length->comparison, length->constant);
	if (!empty) {
		return nullptr;
	}
	changes_made = true;
	auto empty_value =
	    length->input->GetReturnType() == LogicalType::BLOB ? Value::BLOB_RAW(std::string()) : Value(std::string());
	return BoundComparisonExpression::Create(*empty ? ExpressionType::COMPARE_EQUAL : ExpressionType::COMPARE_NOTEQUAL,
	                                         length->input->Copy(),
	                                         std::make_unique<BoundConstantExpression>(std::move(empty_value)));
}

} // namespace duckdb
