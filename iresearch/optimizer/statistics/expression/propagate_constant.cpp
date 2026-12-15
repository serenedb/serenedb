#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/storage/statistics/distinct_statistics.hpp"
#include "iresearch/storage/statistics/list_stats.hpp"
#include "iresearch/storage/statistics/struct_stats.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> StatisticsPropagator::StatisticsFromValue(const Value &input) {
	return BaseStatistics::FromConstant(input).ToUnique();
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundConstantExpression &constant,
                                                                     std::unique_ptr<Expression> &expr_ptr) {
	return StatisticsFromValue(constant.GetValue());
}

} // namespace duckdb
