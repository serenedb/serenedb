#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

OrderPreservationType PhysicalPlanGenerator::OrderPreservationRecursive(PhysicalOperator &op) {
	if (op.IsSource()) {
		return op.SourceOrder();
	}

	auto result = OrderPreservationType::INSERTION_ORDER;
	idx_t child_idx = 0;
	for (auto &child : op.children) {
		// Do not take the materialization phase of physical CTEs into account
		if (op.type == PhysicalOperatorType::CTE && child_idx == 0) {
			child_idx++;
			continue;
		}
		auto child_preservation = OrderPreservationRecursive(child);
		const bool later_child_may_fix_order =
		    op.type == PhysicalOperatorType::UNION && child_preservation == OrderPreservationType::NO_ORDER;
		if (later_child_may_fix_order) {
			result = child_preservation;
		} else if (child_preservation != OrderPreservationType::INSERTION_ORDER) {
			return child_preservation;
		}
		child_idx++;
	}
	return result;
}

bool PhysicalPlanGenerator::PreserveInsertionOrder(ClientContext &context, PhysicalOperator &plan) {
	auto preservation_type = OrderPreservationRecursive(plan);
	if (preservation_type == OrderPreservationType::FIXED_ORDER) {
		// always need to maintain preservation order
		return true;
	}
	if (preservation_type == OrderPreservationType::NO_ORDER) {
		// never need to preserve order
		return false;
	}
	// preserve insertion order - check flags
	if (!Settings::Get<PreserveInsertionOrderSetting>(context)) {
		// preserving insertion order is disabled by config
		return false;
	}
	return true;
}

bool PhysicalPlanGenerator::PreserveInsertionOrder(PhysicalOperator &plan) {
	return PreserveInsertionOrder(context, plan);
}

bool PhysicalPlanGenerator::UseBatchIndex(ClientContext &context, PhysicalOperator &plan) {
	if (TaskScheduler::QueryThreads(context) == 1) {
		// batch index usage only makes sense if we are using multiple threads
		return false;
	}
	return plan.AllSourcesSupport(OperatorPartitionInfo::BatchIndex());
}

bool PhysicalPlanGenerator::UseBatchIndex(PhysicalOperator &plan) {
	return UseBatchIndex(context, plan);
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalInsert &op) {
	optional_ptr<PhysicalOperator> plan;
	if (!op.children.empty()) {
		D_ASSERT(op.children.size() == 1);
		plan = CreatePlan(*op.children[0]);
	}
	dependencies.AddDependency(op.table);
	return op.table.catalog.PlanInsert(context, *this, op, plan);
}

} // namespace duckdb
