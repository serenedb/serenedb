#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/alter.hpp"
#include "server/execution/command/alter.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalAlter &op) {
	return Make<PhysicalAlter>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
