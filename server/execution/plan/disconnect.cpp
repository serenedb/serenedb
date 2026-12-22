#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/disconnect.hpp"
#include "server/execution/command/disconnect.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalDisconnect &op) {
	return Make<PhysicalDisconnect>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
