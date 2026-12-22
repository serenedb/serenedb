#include "server/execution/scan/column_data_scan.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/column_data_get.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalColumnDataGet &op) {
	D_ASSERT(op.children.empty());
	D_ASSERT(op.collection);
	op.ResolveOperatorTypes();
	return Make<PhysicalColumnDataScan>(op.types, PhysicalOperatorType::COLUMN_DATA_SCAN, op.estimated_cardinality,
	                                    std::move(op.collection), op.GetColumnIds());
}

} // namespace duckdb
