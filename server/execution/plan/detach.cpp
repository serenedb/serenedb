#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/detach.hpp"
#include "server/execution/command/detach.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalDetach &op) {
	return Make<PhysicalDetach>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
