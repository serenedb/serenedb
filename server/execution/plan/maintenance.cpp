#include "server/execution/command/checkpoint.hpp"
#include "server/execution/command/discard.hpp"
#include "server/execution/command/execute_job.hpp"
#include "server/execution/command/reindex.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/planner/operator/checkpoint.hpp"
#include "server/planner/operator/discard.hpp"
#include "server/planner/operator/execute_job.hpp"
#include "server/planner/operator/reindex.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalDiscard &op) {
	return Make<PhysicalDiscard>(op.target, op.estimated_cardinality);
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCheckpoint &op) {
	return Make<PhysicalCheckpoint>(op.database, op.force, op.estimated_cardinality);
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalExecuteJob &op) {
	return Make<PhysicalExecuteJob>(op.job, op.estimated_cardinality);
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalReindex &op) {
	return Make<PhysicalReindex>(op.catalog, std::move(op.index), op.estimated_cardinality);
}

} // namespace duckdb
