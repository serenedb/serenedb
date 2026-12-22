#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {
class ClientContext;
class Optimizer;

struct OptimizerPassInput {
	ClientContext &context;
	Optimizer &optimizer;
};

} // namespace duckdb
