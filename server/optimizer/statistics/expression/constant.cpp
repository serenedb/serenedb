#include "server/optimizer/statistics_propagator.hpp"
#include "server/planner/expression/constant.hpp"
#include "iresearch/types/statistics/distinct.hpp"
#include "iresearch/types/statistics/list.hpp"
#include "iresearch/types/statistics/struct.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> StatisticsPropagator::StatisticsFromValue(const Value &input) {
	return BaseStatistics::FromConstant(input).ToUnique();
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundConstantExpression &constant,
                                                                     std::unique_ptr<Expression> &expr_ptr) {
	return StatisticsFromValue(constant.GetValue());
}

} // namespace duckdb
