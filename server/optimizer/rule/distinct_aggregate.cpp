#include "server/optimizer/rule/distinct_aggregate.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/aggregate.hpp"

namespace duckdb {

DistinctAggregateOptimizer::DistinctAggregateOptimizer(ExpressionRewriter &rewriter) : Rule(rewriter) {
	root = std::make_unique<ExpressionMatcher>();
	root->expr_class = ExpressionClass::BOUND_AGGREGATE;
}

std::unique_ptr<Expression> DistinctAggregateOptimizer::Apply(ClientContext &context, BoundAggregateExpression &aggr,
                                                         bool &changes_made) {
	if (!aggr.IsDistinct()) {
		// no DISTINCT defined
		return nullptr;
	}
	if (aggr.Function().GetDistinctDependent() == AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT) {
		// not a distinct-sensitive aggregate but we have an DISTINCT modifier - remove it
		aggr.GetAggregateTypeMutable() = AggregateType::NON_DISTINCT;
		changes_made = true;
		return nullptr;
	}
	return nullptr;
}

std::unique_ptr<Expression> DistinctAggregateOptimizer::Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings,
                                                         bool &changes_made, bool is_root) {
	auto &aggr = bindings[0].get().Cast<BoundAggregateExpression>();
	return Apply(rewriter.context, aggr, changes_made);
}

DistinctWindowedOptimizer::DistinctWindowedOptimizer(ExpressionRewriter &rewriter) : Rule(rewriter) {
	root = std::make_unique<ExpressionMatcher>();
	root->expr_class = ExpressionClass::BOUND_WINDOW;
}

std::unique_ptr<Expression> DistinctWindowedOptimizer::Apply(ClientContext &context, BoundWindowExpression &wexpr,
                                                        bool &changes_made) {
	if (!wexpr.Distinct()) {
		// no DISTINCT defined
		return nullptr;
	}
	if (!wexpr.AggregateFunction()) {
		// not an aggregate
		return nullptr;
	}
	if (wexpr.AggregateFunction()->GetDistinctDependent() == AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT) {
		// not a distinct-sensitive aggregate but we have an DISTINCT modifier - remove it
		wexpr.DistinctMutable() = false;
		changes_made = true;
		return nullptr;
	}
	return nullptr;
}

std::unique_ptr<Expression> DistinctWindowedOptimizer::Apply(LogicalOperator &op, std::vector<std::reference_wrapper<Expression>> &bindings,
                                                        bool &changes_made, bool is_root) {
	auto &wexpr = bindings[0].get().Cast<BoundWindowExpression>();
	return Apply(rewriter.context, wexpr, changes_made);
}

} // namespace duckdb
