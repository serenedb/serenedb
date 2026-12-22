#pragma once

#include "iresearch/optimizer/optimizer_pass.hpp"

namespace duckdb {

struct SpatialJoinOptimizer {
	static void Optimize(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
};

} // namespace duckdb
