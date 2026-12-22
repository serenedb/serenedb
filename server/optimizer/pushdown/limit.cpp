#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/limit.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownLimit(std::unique_ptr<LogicalOperator> op) {
	auto &limit = op->Cast<LogicalLimit>();

	if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE && limit.limit_val.GetConstantValue() == 0) {
		return std::make_unique<LogicalEmptyResult>(std::move(op));
	}

	return FinishPushdown(std::move(op));
}

} // namespace duckdb
