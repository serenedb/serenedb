#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundColumnRefExpression &colref,
                                                                     std::unique_ptr<Expression> &expr_ptr) {
	auto stats = statistics_map.find(colref.Binding());
	if (stats == statistics_map.end()) {
		return nullptr;
	}
	return stats->second->ToUnique();
}

} // namespace duckdb
