#pragma once

#include "iresearch/utils/basics.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {
class ClientContext;
class Optimizer;

struct OptimizerPassInput {
	ClientContext &context;
	Optimizer &optimizer;
};

} // namespace duckdb
