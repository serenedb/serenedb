#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/transaction.hpp"
#include "server/execution/command/transaction.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalTransaction &op) {
	return Make<PhysicalTransaction>(std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
