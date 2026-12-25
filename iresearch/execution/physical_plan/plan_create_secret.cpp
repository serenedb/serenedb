#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_create_secret.hpp"
#include "iresearch/execution/operator/helper/physical_create_secret.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCreateSecret &op) {
	return Make<PhysicalCreateSecret>(op.secret_input, op.estimated_cardinality);
}

} // namespace duckdb
