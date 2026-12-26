////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/rule/not_conjunction_simplification.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/common/enums/expression_type.hpp"

namespace duckdb {

NotConjunctionSimplificationRule::NotConjunctionSimplificationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	auto op = std::make_unique<ExpressionMatcher>(ExpressionClass::BOUND_OPERATOR);
	op->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(ExpressionType::OPERATOR_NOT);
	root = std::move(op);
}

std::unique_ptr<Expression> NotConjunctionSimplificationRule::Apply(LogicalOperator &op,
                                                               std::vector<std::reference_wrapper<Expression>> &bindings,
                                                               bool &changes_made, bool is_root) {
	auto &not_expr = bindings[0].get().Cast<BoundOperatorExpression>();
	D_ASSERT(not_expr.GetExpressionType() == ExpressionType::OPERATOR_NOT);
	D_ASSERT(not_expr.GetChildren().size() == 1);

	auto &child = not_expr.GetChildrenMutable()[0];
	if (child->GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION ||
	    not_expr.GetRewriteGuard() == RewriteGuard::SCORED) {
		return nullptr;
	}

	auto &conjunction = child->Cast<BoundConjunctionExpression>();
	D_ASSERT(conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND ||
	         conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_OR);
	if (conjunction.IsVolatile() || conjunction.CanThrow()) {
		return nullptr;
	}
	auto negated_type = conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND
	                        ? ExpressionType::CONJUNCTION_OR
	                        : ExpressionType::CONJUNCTION_AND;

	auto result = std::make_unique<BoundConjunctionExpression>(negated_type);
	result->GetChildrenMutable().reserve(conjunction.GetChildren().size());
	for (auto &conj_child : conjunction.GetChildrenMutable()) {
		auto negated_child = std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
		negated_child->GetChildrenMutable().push_back(std::move(conj_child));
		result->GetChildrenMutable().push_back(std::move(negated_child));
	}

	changes_made = true;
	return std::move(result);
}

} // namespace duckdb
