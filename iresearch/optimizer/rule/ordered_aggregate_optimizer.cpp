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

#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/optimizer/aggregate_rewrite.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/optimizer/rule/ordered_aggregate_optimizer.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

OrderedAggregateOptimizer::OrderedAggregateOptimizer(ExpressionRewriter &rewriter) : Rule(rewriter) {
	// we match on an OR expression within a LogicalFilter node
	root = std::make_unique<ExpressionMatcher>();
	root->expr_class = ExpressionClass::BOUND_AGGREGATE;
}

std::unique_ptr<Expression> OrderedAggregateOptimizer::Apply(ClientContext &context, BoundAggregateExpression &aggr,
                                                        std::vector<std::unique_ptr<Expression>> &groups,
                                                        optional_ptr<std::vector<GroupingSet>> grouping_sets,
                                                        bool &changes_made) {
	if (!aggr.GetOrderBys()) {
		// no ORDER BYs defined
		return nullptr;
	}
	if (aggr.Function().GetOrderDependent() == AggregateOrderDependent::NOT_ORDER_DEPENDENT &&
	    absl::c_none_of(aggr.GetOrderBys()->orders,
	                    [](const BoundOrderByNode &order) { return order.expression->IsVolatile(); })) {
		// not an order dependent aggregate but we have an ORDER BY clause - remove it
		aggr.GetOrderBysMutable().reset();
		changes_made = true;
		return nullptr;
	}

	// Remove unnecessary ORDER BY clauses and return if nothing remains
	if (aggr.GetOrderBysMutable()->Simplify(groups, grouping_sets)) {
		aggr.GetOrderBysMutable().reset();
		changes_made = true;
		return nullptr;
	}

	AggregateRewriteInput input(context, aggr);
	auto rewrite = TryDirectAggregateRewrite(input);
	changes_made |= rewrite != nullptr;
	return rewrite;
}

std::unique_ptr<Expression> OrderedAggregateOptimizer::Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings,
                                                        bool &changes_made, bool is_root) {
	auto &aggr = bindings[0].get().Cast<BoundAggregateExpression>();

	// only apply to LogicalAggregate nodes
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return nullptr;
	}
	// don't rewrite state-export aggregates - the rewrite would lose the STATE_EXPORT mode
	if (aggr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT) {
		return nullptr;
	}

	return Apply(rewriter.context, aggr, op.Cast<LogicalAggregate>().groups, op.Cast<LogicalAggregate>().grouping_sets,
	             changes_made);
}

} // namespace duckdb
