#include "server/execution/scan/dummy_scan.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/dummy_scan.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalDummyScan &op) {
	D_ASSERT(op.children.empty());
	return Make<PhysicalDummyScan>(op.types, op.estimated_cardinality);
}

} // namespace duckdb
