#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/execution/operator/persistent/physical_merge_into.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_merge_into.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Plan Merge Into
//===--------------------------------------------------------------------===//
// Each MERGE action is lowered to the connector's own INSERT / UPDATE / DELETE
// operator by delegating to PlanInsert/PlanUpdate/PlanDelete, exactly as the
// postgres connector does. UPDATE/DELETE therefore inherit the requirement that
// the target has a single integer PRIMARY KEY (the ClickHouse row identifier).
static std::unique_ptr<MergeIntoOperator> ClickHousePlanMergeIntoAction(ClickHouseCatalog &catalog, ClientContext &context,
                                                                   LogicalMergeInto &op, PhysicalPlanGenerator &planner,
                                                                   BoundMergeIntoAction &action,
                                                                   PhysicalOperator &child_plan) {
	auto result = std::make_unique<MergeIntoOperator>();

	result->action_type = action.action_type;
	result->condition = std::move(action.condition);
	std::vector<std::unique_ptr<BoundConstraint>> bound_constraints;
	for (auto &constraint : op.bound_constraints) {
		bound_constraints.push_back(constraint->Copy());
	}

	switch (action.action_type) {
	case MergeActionType::MERGE_UPDATE: {
		if (action.columns.empty()) {
			// not updating any columns
			result->action_type = MergeActionType::MERGE_DO_NOTHING;
			break;
		}
		LogicalUpdate update(op.table);
		for (auto &def : op.bound_defaults) {
			update.bound_defaults.push_back(def->Copy());
		}
		update.bound_constraints = std::move(bound_constraints);
		update.expressions = std::move(action.expressions);
		update.columns = std::move(action.columns);
		update.update_is_del_and_insert = action.update_is_del_and_insert;
		update.update_column_count = action.update_column_count;
		result->op = catalog.PlanUpdate(context, planner, update, child_plan);
		break;
	}
	case MergeActionType::MERGE_DELETE: {
		LogicalDelete delete_op(op.table, TableIndex(0));
		auto ref = std::make_unique<BoundReferenceExpression>(LogicalType::BIGINT, op.row_id_start);
		delete_op.expressions.push_back(std::move(ref));
		delete_op.bound_constraints = std::move(bound_constraints);
		result->op = catalog.PlanDelete(context, planner, delete_op, child_plan);
		break;
	}
	case MergeActionType::MERGE_INSERT: {
		LogicalInsert insert_op(op.table, TableIndex(0));
		insert_op.bound_constraints = std::move(bound_constraints);
		for (auto &def : op.bound_defaults) {
			insert_op.bound_defaults.push_back(def->Copy());
		}
		result->expressions = std::move(action.expressions);
		result->op = catalog.PlanInsert(context, planner, insert_op, child_plan);
		break;
	}
	case MergeActionType::MERGE_ERROR:
		result->expressions = std::move(action.expressions);
		break;
	case MergeActionType::MERGE_DO_NOTHING:
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported merge action"));
	}
	return result;
}

PhysicalOperator &ClickHouseCatalog::PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
                                                   LogicalMergeInto &op, PhysicalOperator &plan) {
	if (op.return_chunk) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RETURNING is not implemented for ClickHouse MERGE INTO"));
	}
	std::map<MergeActionCondition, std::vector<std::unique_ptr<MergeIntoOperator>>> actions;

	// plan the merge into clauses
	idx_t write_count = 0;
	for (auto &entry : op.actions) {
		std::vector<std::unique_ptr<MergeIntoOperator>> planned_actions;
		for (auto &action : entry.second) {
			if (action->action_type == MergeActionType::MERGE_INSERT ||
			    action->action_type == MergeActionType::MERGE_UPDATE ||
			    action->action_type == MergeActionType::MERGE_DELETE) {
				write_count++;
			}
			planned_actions.push_back(ClickHousePlanMergeIntoAction(*this, context, op, planner, *action, plan));
		}
		actions.emplace(entry.first, std::move(planned_actions));
	}

	return planner.Make<PhysicalMergeInto>(op.types, plan, std::move(actions), op.row_id_start, op.source_marker, false,
	                                       op.return_chunk, write_count > 1);
}

} // namespace duckdb
