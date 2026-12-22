//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/count_window_elimination.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/optimizer/optimizer.hpp"

#include "server/optimizer/column_binding_replacer.hpp"
#include "server/planner/bound_parameter_map.hpp"

namespace duckdb {

class WindowSelfJoinOptimizer {
public:
	static bool CanOptimize(const LogicalOperator &op);

	explicit WindowSelfJoinOptimizer(Optimizer &optimizer);

	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op);

private:
	bool CanOptimize(const BoundWindowExpression &w_expr, const BoundWindowExpression &w_expr0) const;
	std::unique_ptr<LogicalOperator> OptimizeInternal(std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer &replacer);

	Optimizer &optimizer;
	//! The parameters of the enclosing PREPARE, which copied parameter expressions must keep pointing to
	optional_ptr<bound_parameter_map_t> parameter_data;
};

} // namespace duckdb
