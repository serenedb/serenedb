#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/attach.hpp"
#include "server/execution/command/attach.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalAttach &op) {
	return Make<PhysicalAttach>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
