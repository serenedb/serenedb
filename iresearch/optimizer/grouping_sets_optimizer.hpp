//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/grouping_sets_optimizer.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"

namespace duckdb {
class Optimizer;

//! The GroupingSetsOptimizer rewrites aggregates over multiple grouping sets (ROLLUP/CUBE/GROUPING SETS) into
//! explicit aggregate branches. Compatible aggregates use a cascade that combines exported states; other aggregates
//! use one branch per grouping set over a shared materialized input.
class GroupingSetsOptimizer : public LogicalOperatorVisitor {
public:
	explicit GroupingSetsOptimizer(Optimizer &optimizer, bool mandatory_aggregate_lowering = false);

	void VisitOperator(std::unique_ptr<LogicalOperator> &op) override;

private:
	bool TryRewriteGroupingSets(std::unique_ptr<LogicalOperator> &op);
	bool TryExpandGroupingSets(std::unique_ptr<LogicalOperator> &op);
	std::unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, std::unique_ptr<Expression> *expr_ptr) override;

private:
	Optimizer &optimizer;
	bool mandatory_aggregate_lowering;
	column_binding_map_t<ColumnBinding> replacement_map;
};
} // namespace duckdb
