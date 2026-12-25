#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"

namespace duckdb {

static bool IsNullWithoutRow(ClientContext &context, const Expression &value) {
	auto without_row = value.Copy();
	ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
	    without_row, [](BoundColumnRefExpression &column, std::unique_ptr<Expression> &expr) {
		    expr = std::make_unique<BoundConstantExpression>(Value(column.GetReturnType()));
	    });
	Value result;
	return without_row->IsFoldable() && ExpressionExecutor::TryEvaluateFoldable(context, *without_row, result) &&
	       result.IsNull();
}

BindResult ExpressionBinder::BindExpression(CaseExpression &expr, idx_t depth) {
	// first try to bind the children of the case expression
	ErrorData error;
	auto nullable = BindContext::GetNullableValue(expr);
	if (nullable && !BindContext::GetNullableRow(expr)) {
		auto value_expr = nullable->then_expr->Copy();
		auto value = BindChild(value_expr, depth, error);
		if (error.HasError()) {
			return BindResult(std::move(error));
		}
		if (IsNullWithoutRow(context, *value)) {
			return BindResult(std::move(value));
		}
	}
	std::vector<std::pair<std::unique_ptr<Expression>, std::unique_ptr<Expression>>> checks;
	for (auto &check : expr.CaseChecksMutable()) {
		std::unique_ptr<Expression> tested;
		if (expr.Operand()) {
			auto operand = expr.Operand()->Copy();
			tested = BindChild(operand, depth, error);
		}
		auto when_expr = BindChild(check.when_expr, depth, error);
		auto then_expr = BindChild(check.then_expr, depth, error);
		if (tested && when_expr) {
			[[maybe_unused]] const auto prepared =
			    PrepareComparison(ExpressionType::COMPARE_EQUAL, tested, when_expr, error);
			D_ASSERT(prepared);
			when_expr = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(tested),
			                                              std::move(when_expr));
		}
		checks.emplace_back(std::move(when_expr), std::move(then_expr));
	}
	auto else_expr = BindChild(expr.ElseMutable(), depth, error);
	if (error.HasError()) {
		return BindResult(std::move(error));
	}
	// the children have been successfully resolved
	// figure out the result type of the CASE expression
	auto return_type = ExpressionBinder::GetExpressionReturnType(*else_expr);
	for (auto &check : checks) {
		auto then_type = ExpressionBinder::GetExpressionReturnType(*check.second);
		if (!LogicalType::TryGetMaxLogicalType(context, return_type, then_type, return_type)) {
			throw BinderException(
			    expr, "Cannot mix values of type %s and %s in CASE expression - an explicit cast is required",
			    return_type.ToString(), then_type.ToString());
		}
	}

	// bind all the individual components of the CASE statement
	auto result = std::make_unique<BoundCaseExpression>(return_type);
	for (auto &check : checks) {
		BoundCaseCheck result_check;
		result_check.when_expr =
		    BoundCastExpression::AddCastToType(binder, std::move(check.first), LogicalType::BOOLEAN);
		result_check.then_expr = BoundCastExpression::AddCastToType(binder, std::move(check.second), return_type);
		result->CaseChecksMutable().push_back(std::move(result_check));
	}
	result->ElseMutable() = BoundCastExpression::AddCastToType(binder, std::move(else_expr), return_type);
	return BindResult(std::move(result));
}
} // namespace duckdb
