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

//! The JoinFilterPushdownOptimizer links comparison joins to data sources to enable dynamic execution-time filter
//! pushdown
class JoinFilterPushdownOptimizer : public LogicalOperatorVisitor {
public:
	explicit JoinFilterPushdownOptimizer(Optimizer &optimizer);

public:
	void VisitOperator(LogicalOperator &op) override;
	static void GetPushdownFilterTargets(LogicalOperator &op, std::vector<JoinFilterPushdownColumn> columns,
	                                     std::vector<PushdownFilterTarget> &targets, bool for_scan_order = false,
	                                     bool stop_at_breakers = false);
	static void GetBoundFilterTargets(LogicalOperator &producer, std::vector<JoinFilterPushdownColumn> columns,
	                                  std::vector<PushdownFilterTarget> &targets, bool for_scan_order);

	static bool IsFiltering(const LogicalOperator &op, reference_map_t<const LogicalOperator, bool> &filtering);

private:
	void GenerateJoinFilters(LogicalComparisonJoin &join);

private:
	Optimizer &optimizer;
	reference_map_t<const LogicalOperator, bool> filtering;
};
} // namespace duckdb
