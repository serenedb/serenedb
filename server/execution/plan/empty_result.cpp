#include "server/execution/scan/empty_result.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/empty_result.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalEmptyResult &op) {
	D_ASSERT(op.children.size() == 0);
	return Make<PhysicalEmptyResult>(op.types, op.estimated_cardinality);
}

} // namespace duckdb
