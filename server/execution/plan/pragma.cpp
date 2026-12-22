#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/pragma.hpp"

#include "server/execution/command/pragma.hpp"
namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalPragma &op) {
	return Make<PhysicalPragma>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
