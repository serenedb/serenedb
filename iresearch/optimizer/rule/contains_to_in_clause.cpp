#include "iresearch/optimizer/rule/contains_to_in_clause.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include <algorithm>

namespace duckdb {

ContainsToInClauseRule::ContainsToInClauseRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	auto func = std::make_unique<FunctionExpressionMatcher>();
	static const case_insensitive_set_view_t functions {"contains", "list_contains", "list_has", "array_contains",
	                                                    "array_has"};
	func->function = std::make_unique<ManyFunctionMatcher>(&functions);
	func->matchers.push_back(std::make_unique<FoldableConstantMatcher>());
	func->matchers.push_back(std::make_unique<ExpressionMatcher>());
	func->policy = SetMatcher::Policy::ORDERED;
	root = std::move(func);
}

std::unique_ptr<Expression> ContainsToInClauseRule::Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings,
                                                     bool &changes_made, bool is_root) {
	auto &expr = bindings[0].get().Cast<BoundFunctionExpression>();
	auto &list_arg = expr.GetChildren()[0];
	auto &probe_arg = expr.GetChildren()[1];

	Value list_val;
	if (list_arg->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	    list_arg->GetReturnType().id() == LogicalTypeId::LIST &&
	    !ListType::GetChildType(list_arg->GetReturnType()).IsNested() &&
	    list_arg->Cast<BoundConstantExpression>().GetValue().type() == list_arg->GetReturnType()) {
		list_val = list_arg->Cast<BoundConstantExpression>().GetValue();
		if (!list_val.IsNull() && ListValue::GetChildren(list_val).size() + 1 >
		                              ExpressionExecutor::MAX_FOLDED_VALUE_SIZE / sizeof(Value)) {
			return nullptr;
		}
	} else if (!ExpressionExecutor::TryEvaluateFoldable(GetContext(), *list_arg, list_val)) {
		return nullptr;
	}

	// Null list: result is always NULL regardless of the probe value.
	if (list_val.IsNull()) {
		changes_made = true;
		return std::make_unique<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
	}

	// For other types (i.e., string/map/struct) leave them alone.
	if (list_val.type().id() != LogicalTypeId::LIST) {
		return nullptr;
	}

	const auto &elements = ListValue::GetChildren(list_val);
	if (std::ranges::all_of(elements, &Value::IsNull)) {
		changes_made = true;
		return ExpressionRewriter::ConstantOrNull(GetContext(), probe_arg->Copy(), Value::BOOLEAN(false));
	}

	// Fully constant probe: let constant folding handle it.
	if (probe_arg->IsFoldable()) {
		return nullptr;
	}

	auto in_expr = std::make_unique<BoundOperatorExpression>(ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
	auto &children = in_expr->GetChildrenMutable();
	children.reserve(elements.size() + 1);
	children.push_back(probe_arg->Copy());
	const auto &child_type = ListType::GetChildType(list_val.type());
	for (const auto &elem : elements) {
		if (!elem.IsNull()) {
			children.push_back(std::make_unique<BoundConstantExpression>(
			    elem.type() == child_type ? elem : elem.DefaultCastAs(child_type)));
		}
	}
	changes_made = true;
	return std::move(in_expr);
}

} // namespace duckdb
