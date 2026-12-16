//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_filter_pushdown_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/reference_map.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/column_binding_map.hpp"

namespace duckdb {
class Optimizer;
struct JoinFilterPushdownColumn;
struct PushdownFilterTarget;

enum class EqualityPropagation { DISABLED, ENABLED };

//! The JoinFilterPushdownOptimizer links comparison joins to data sources to enable dynamic execution-time filter
//! pushdown
class JoinFilterPushdownOptimizer : public LogicalOperatorVisitor {
public:
	explicit JoinFilterPushdownOptimizer(Optimizer &optimizer);

public:
	void VisitOperator(LogicalOperator &op) override;
	//! Find scan targets independently for each column, allowing both NULL-retaining and NULL-rejecting filters.
	//! Equality propagation can return multiple equivalent columns per scan; single-column callers leave it disabled.
	static void GetPushdownFilterTargets(LogicalOperator &op, std::vector<JoinFilterPushdownColumn> columns,
	                                     std::vector<PushdownFilterTarget> &targets,
	                                     EqualityPropagation equality_propagation = EqualityPropagation::DISABLED,
	                                     bool for_scan_order = false);

	static bool IsFiltering(const LogicalOperator &op, reference_map_t<const LogicalOperator, bool> &filtering);

private:
	void GenerateJoinFilters(LogicalComparisonJoin &join);

private:
	Optimizer &optimizer;
	reference_map_t<const LogicalOperator, bool> filtering;
};
} // namespace duckdb
