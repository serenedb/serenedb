#include "iresearch/execution/operator/helper/physical_external_resource.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_external_resource.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalExternalResource &op) {
	return Make<PhysicalExternalResource>(std::move(op.data), op.estimated_cardinality);
}

} // namespace duckdb
