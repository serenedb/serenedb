#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_reset.hpp"
#include "iresearch/execution/operator/helper/physical_reset.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalReset &op) {
	return Make<PhysicalReset>(op.name, op.scope, op.statement, op.estimated_cardinality);
}

} // namespace duckdb
