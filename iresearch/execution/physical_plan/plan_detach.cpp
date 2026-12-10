#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_detach.hpp"
#include "iresearch/execution/operator/schema/physical_detach.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalDetach &op) {
	return Make<PhysicalDetach>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
