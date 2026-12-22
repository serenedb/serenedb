#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_pragma.hpp"

#include "iresearch/execution/operator/helper/physical_pragma.hpp"
namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalPragma &op) {
	return Make<PhysicalPragma>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
