#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/drop.hpp"
#include "server/execution/command/drop.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalDrop &op) {
	return Make<PhysicalDrop>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
