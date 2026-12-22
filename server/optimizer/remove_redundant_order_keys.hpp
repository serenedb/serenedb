//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/remove_redundant_order_keys.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/planner/operator/operator.hpp"

namespace duckdb {

class RemoveRedundantOrderKeys {
public:
	void Optimize(LogicalOperator &op);
};

} // namespace duckdb
