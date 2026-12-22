#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_disconnect.hpp"
#include "iresearch/execution/operator/helper/physical_disconnect.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalDisconnect &op) {
	return Make<PhysicalDisconnect>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
