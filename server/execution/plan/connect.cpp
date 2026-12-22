#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/connect.hpp"
#include "server/execution/command/connect.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalConnect &op) {
	return Make<PhysicalConnect>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
