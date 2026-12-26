//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/partitioned_execution.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class Optimizer;

class PartitionedExecution {
public:
	PartitionedExecution(Optimizer &optimizer, std::unique_ptr<LogicalOperator> &root);

public:
	void Optimize(std::unique_ptr<LogicalOperator> &op, optional_ptr<const LogicalOperator> limit = nullptr);

private:
	Optimizer &optimizer;
	std::unique_ptr<LogicalOperator> &root;
	const idx_t num_threads;
};

} // namespace duckdb
