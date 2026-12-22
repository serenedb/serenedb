#include "server/execution/scan/column_data_scan.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/delim_get.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalDelimGet &op) {
	// Create a PhysicalChunkScan without an owned_collection.
	// We'll add the collection later.
	D_ASSERT(op.children.empty());
	return Make<PhysicalColumnDataScan>(op.types, PhysicalOperatorType::DELIM_SCAN, op.estimated_cardinality, nullptr);
}

} // namespace duckdb
