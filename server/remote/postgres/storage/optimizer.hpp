//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/database/config.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/optimizer/pass.hpp"

namespace duckdb {

class PostgresOptimizer {
public:
	static void Optimize(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
};

} // namespace duckdb
