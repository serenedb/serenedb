#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/reset.hpp"
#include "server/execution/command/reset.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalReset &op) {
	return Make<PhysicalReset>(op.name, op.scope, op.estimated_cardinality);
}

} // namespace duckdb
