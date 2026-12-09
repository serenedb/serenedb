#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_load.hpp"
#include "iresearch/execution/operator/helper/physical_load.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalLoad &op) {
	return Make<PhysicalLoad>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
