#include "server/execution/command/external_resource.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/external_resource.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalExternalResource &op) {
	return Make<PhysicalExternalResource>(std::move(op.data), op.estimated_cardinality);
}

} // namespace duckdb
