#include "iresearch/execution/operator/helper/physical_checkpoint.hpp"
#include "iresearch/execution/operator/helper/physical_discard.hpp"
#include "iresearch/execution/operator/helper/physical_execute_job.hpp"
#include "iresearch/execution/operator/helper/physical_reindex.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_checkpoint.hpp"
#include "iresearch/planner/operator/logical_discard.hpp"
#include "iresearch/planner/operator/logical_execute_job.hpp"
#include "iresearch/planner/operator/logical_reindex.hpp"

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
