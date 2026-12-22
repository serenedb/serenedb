//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/config.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/optimizer/optimizer_pass.hpp"

namespace duckdb {

class PostgresOptimizer {
public:
	static void Optimize(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
};

} // namespace duckdb
