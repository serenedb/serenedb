//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/sampling_pushdown.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include <memory>

namespace duckdb {
class ClientContext;
class Optimizer;

class SamplingPushdown {
public:
	explicit SamplingPushdown(ClientContext &context) : context(context) {
	}
	//! Optimize SYSTEM SAMPLING + SCAN to SAMPLE SCAN
	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op);

private:
	ClientContext &context;
};

} // namespace duckdb
