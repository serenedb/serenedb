#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/copy_database.hpp"
#include "server/execution/copy/copy_database.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCopyDatabase &op) {
	return Make<PhysicalCopyDatabase>(op.types, op.estimated_cardinality, std::move(op.info));
}

} // namespace duckdb
