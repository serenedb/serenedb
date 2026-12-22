#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_attach.hpp"
#include "iresearch/execution/operator/schema/physical_attach.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalAttach &op) {
	return Make<PhysicalAttach>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
