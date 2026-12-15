//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/clickhouse_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/config.hpp"
#include "iresearch/optimizer/optimizer_pass.hpp"

namespace duckdb {

class ClickHouseOptimizer {
public:
	static void Optimize(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
};

} // namespace duckdb
