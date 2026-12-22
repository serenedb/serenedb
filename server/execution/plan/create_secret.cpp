#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/create_secret.hpp"
#include "server/execution/command/create_secret.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCreateSecret &op) {
	return Make<PhysicalCreateSecret>(op.secret_input, op.estimated_cardinality);
}

} // namespace duckdb
