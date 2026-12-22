#include "server/execution/projection/pivot.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/pivot.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalPivot &op) {
	D_ASSERT(op.children.size() == 1);
	auto &plan = CreatePlan(*op.children[0]);
	return Make<PhysicalPivot>(std::move(op.types), plan, std::move(op.bound_pivot));
}

} // namespace duckdb
