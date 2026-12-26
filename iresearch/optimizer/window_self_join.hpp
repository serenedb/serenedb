//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/count_window_elimination.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/optimizer.hpp"

#include "iresearch/optimizer/column_binding_replacer.hpp"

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
};

} // namespace duckdb
