#include "iresearch/optimizer/rule/octet_length.hpp"

#include "iresearch/common/optional.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"

namespace duckdb {

namespace {

unique_ptr<Expression> OctetLength(ClientContext &context, unique_ptr<Expression> input) {
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(input));
	return BindBuiltinScalarFunction(context, OctetLengthFun::Name, std::move(arguments));
}

optional<bool> EmptinessOf(ExpressionType comparison_type, const hugeint_t &value) {
	const bool zero = value == hugeint_t(0);
	const bool one = value == hugeint_t(1);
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
	return nullopt;
}

} // namespace

OctetLengthRule::OctetLengthRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	static const case_insensitive_set_view_t functions {StrlenFun::Name, LengthFun::Name, LenFun::Name,
	                                                    CharLengthFun::Name, CharacterLengthFun::Name};
	auto function = make_uniq<FunctionExpressionMatcher>();
	function->function = make_uniq<ManyFunctionMatcher>(&functions);
	function->policy = SetMatcher::Policy::SOME;
	root = std::move(function);
}

unique_ptr<Expression> OctetLengthRule::Apply(LogicalOperator &op, vector<reference<Expression>> &bindings,
                                              bool &changes_made, bool is_root) {
	auto &length = bindings[0].get().Cast<BoundFunctionExpression>();
	if (length.GetChildren().size() != 1) {
		return nullptr;
	}
	if (length.Function().GetName() != StrlenFun::Name &&
	    !(ExpressionFilter::IsCharacterLength(length.Function().GetName()) &&
	      length.GetChildren()[0]->GetReturnType() == LogicalType::BLOB)) {
		return nullptr;
	}
	changes_made = true;
	return OctetLength(rewriter.context, std::move(length.GetChildrenMutable()[0]));
}

EmptinessRule::EmptinessRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	auto comparison = make_uniq<ComparisonExpressionMatcher>();
	comparison->policy = SetMatcher::Policy::UNORDERED;
	comparison->matchers.push_back(make_uniq<ExpressionMatcher>());
	comparison->matchers.push_back(make_uniq<ConstantExpressionMatcher>());
	root = std::move(comparison);
}

unique_ptr<Expression> EmptinessRule::Apply(LogicalOperator &op, vector<reference<Expression>> &bindings,
                                            bool &changes_made, bool is_root) {
	auto &comparison = bindings[0].get().Cast<BoundFunctionExpression>();
	auto &side = bindings[1].get();
	auto &constant = bindings[2].get().Cast<BoundConstantExpression>().GetValue();
	if (constant.IsNull() || !constant.type().IsIntegral()) {
		return nullptr;
	}
	auto input = ExpressionFilter::GetByteLengthInput(side);
	if (!input) {
		input = ExpressionFilter::GetCharacterLengthInput(side);
	}
	if (!input || !ExpressionFilter::IsEmptinessType(input->GetReturnType())) {
		return nullptr;
	}
	auto comparison_type = comparison.GetExpressionType();
	if (&BoundComparisonExpression::Left(comparison) != &side) {
		comparison_type = FlipComparisonExpression(comparison_type);
	}
	const auto empty = EmptinessOf(comparison_type, constant.GetValue<hugeint_t>());
	if (!empty) {
		return nullptr;
	}
	changes_made = true;
	auto empty_value = input->GetReturnType() == LogicalType::BLOB ? Value::BLOB_RAW(string()) : Value(string());
	return BoundComparisonExpression::Create(*empty ? ExpressionType::COMPARE_EQUAL : ExpressionType::COMPARE_NOTEQUAL,
	                                         std::move(side.Cast<BoundFunctionExpression>().GetChildrenMutable()[0]),
	                                         make_uniq<BoundConstantExpression>(std::move(empty_value)));
}

} // namespace duckdb
