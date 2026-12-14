//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/row_number_rewriter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include <memory>
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"

namespace duckdb {

class Optimizer;

class RowNumberRewriter {
public:
	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op);

private:
	std::unique_ptr<LogicalOperator> RewritePlan(std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer &replacer);
	bool CanOptimize(LogicalOperator &op);
	std::unique_ptr<LogicalOperator> RewriteGet(std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer &replacer);
};

} // namespace duckdb
