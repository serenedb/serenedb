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

#include "iresearch/planner/subquery/rewrite_correlated_expressions.hpp"

#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_dependent_join.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"

namespace duckdb {

RewriteCorrelatedExpressions::RewriteCorrelatedExpressions(column_binding_map_t<ColumnBinding> current_binding_map,
                                                           column_binding_map_t<ColumnBinding> &correlated_aliases)
    : current_binding_map(std::move(current_binding_map)), correlated_aliases(correlated_aliases) {
}

void RewriteCorrelatedExpressions::Rewrite(LogicalOperator &op, column_binding_map_t<ColumnBinding> current_binding_map,
                                           column_binding_map_t<ColumnBinding> &correlated_aliases) {
	RewriteCorrelatedExpressions rewriter(std::move(current_binding_map), correlated_aliases);
	rewriter.VisitOperator(op);
}

void RewriteCorrelatedExpressions::RewriteJoinOperands(LogicalComparisonJoin &join,
                                                       column_binding_map_t<ColumnBinding> left_binding_map,
                                                       column_binding_map_t<ColumnBinding> right_binding_map,
                                                       column_binding_map_t<ColumnBinding> &correlated_aliases) {
	RewriteCorrelatedExpressions left_rewriter(std::move(left_binding_map), correlated_aliases);
	RewriteCorrelatedExpressions right_rewriter(std::move(right_binding_map), correlated_aliases);
	for (auto &condition : join.conditions) {
		if (condition.IsComparison()) {
			left_rewriter.VisitExpression(&condition.LeftReference());
			right_rewriter.VisitExpression(&condition.RightReference());
		}
	}
}

void RewriteCorrelatedExpressions::RegisterCorrelatedBinding(const ColumnBinding &source_binding,
                                                             const ColumnBinding &target_binding) {
	auto source_entry = correlated_aliases.find(source_binding);
	D_ASSERT(source_entry != correlated_aliases.end());
	auto result = correlated_aliases.emplace(target_binding, source_entry->second);
	if (!result.second) {
		D_ASSERT(result.first->second == source_entry->second);
	}
}

void RewriteCorrelatedExpressions::VisitOperator(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
		VisitOperatorChildren(op);
	}
	// update the bindings in the correlated columns of the dependent join
	if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
		auto &plan = op.Cast<LogicalDependentJoin>();
		for (auto &corr : plan.correlated_columns) {
			auto alias_entry = correlated_aliases.find(corr.binding);
			if (alias_entry != correlated_aliases.end()) {
				auto current_entry = current_binding_map.find(alias_entry->second);
				D_ASSERT(current_entry != current_binding_map.end());
				auto original_binding = corr.binding;
				corr.binding = current_entry->second;
				RegisterCorrelatedBinding(original_binding, corr.binding);
			}
		}
	}
	VisitOperatorExpressions(op);
}

std::unique_ptr<Expression> RewriteCorrelatedExpressions::VisitReplace(BoundColumnRefExpression &expr,
                                                                  std::unique_ptr<Expression> *expr_ptr) {
	if (expr.Depth() == 0) {
		return nullptr;
	}
	auto alias_entry = correlated_aliases.find(expr.Binding());
	if (alias_entry == correlated_aliases.end()) {
		return nullptr;
	}
	auto current_entry = current_binding_map.find(alias_entry->second);
	D_ASSERT(current_entry != current_binding_map.end());
	auto original_binding = expr.Binding();
	if (original_binding == current_entry->second) {
		expr.DepthMutable() = 0;
		return nullptr;
	}
	expr.BindingMutable() = current_entry->second;
	RegisterCorrelatedBinding(original_binding, expr.Binding());
	// The current representative is produced inside the converted algebra. Once a
	// reference points at it, it is local regardless of the original binder depth.
	expr.DepthMutable() = 0;
	return nullptr;
}

RewriteCorrelatedAggregates::RewriteCorrelatedAggregates(
    column_binding_map_t<CorrelatedAggregateReplacement> &replacement_map)
    : replacement_map(replacement_map) {
}

void RewriteCorrelatedAggregates::Rewrite(LogicalOperator &op,
                                          column_binding_map_t<CorrelatedAggregateReplacement> &replacement_map) {
	RewriteCorrelatedAggregates rewriter(replacement_map);
	rewriter.VisitOperator(op);
}

std::unique_ptr<Expression> RewriteCorrelatedAggregates::VisitReplace(BoundColumnRefExpression &expr,
                                                                 std::unique_ptr<Expression> *expr_ptr) {
	auto entry = replacement_map.find(expr.Binding());
	if (entry != replacement_map.end()) {
		// Replace this with CASE WHEN the aggregate group is missing THEN EMPTY_RESULT ELSE AGGREGATE END.
		auto is_null = std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
		is_null->GetChildrenMutable().push_back(
		    std::make_unique<BoundColumnRefExpression>(LogicalType::BIGINT, entry->second.marker));
		auto check = std::move(is_null);
		auto result_if_true = std::make_unique<BoundColumnRefExpression>(expr.GetReturnType(), entry->second.empty_result);
		auto result_if_false = std::move(*expr_ptr);
		return std::make_unique<BoundCaseExpression>(std::move(check), std::move(result_if_true), std::move(result_if_false));
	}
	return nullptr;
}

} // namespace duckdb
