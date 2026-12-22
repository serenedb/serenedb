#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_alter.hpp"
#include "iresearch/execution/operator/schema/physical_alter.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalAlter &op) {
	return Make<PhysicalAlter>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
