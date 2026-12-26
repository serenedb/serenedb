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

#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundAggregateExpression &aggr,
                                                                     std::unique_ptr<Expression> &expr_ptr) {
	std::vector<BaseStatistics> stats;
	stats.reserve(aggr.GetChildren().size());
	for (auto &child : aggr.GetChildrenMutable()) {
		auto stat = PropagateExpression(child);
		if (!stat) {
			stats.push_back(BaseStatistics::CreateUnknown(child->GetReturnType()));
		} else {
			stats.push_back(stat->Copy());
		}
	}
	if (!aggr.Function().GetCallbacks().HasStatisticsCallback()) {
		return nullptr;
	}
	AggregateStatisticsInput input(aggr.BindInfo(), stats, node_stats.get());
	const idx_t child_count = aggr.GetChildren().size();
	auto result = aggr.Function().GetCallbacks().GetStatisticsCallback()(context, aggr, input);
	removed_expressions |= aggr.GetChildren().size() < child_count;
	return result;
}

} // namespace duckdb
