#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/execution/operator/persistent/physical_merge_into.hpp"
#include "iresearch/planner/operator/logical_merge_into.hpp"
#include "iresearch/postgres/storage/postgres_update.hpp"
#include "iresearch/postgres/storage/postgres_delete.hpp"
#include "iresearch/postgres/storage/postgres_insert.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Plan Merge Into
//===--------------------------------------------------------------------===//
std::unique_ptr<MergeIntoOperator> PostgresPlanMergeIntoAction(PostgresCatalog &catalog, ClientContext &context,
                                                          LogicalMergeInto &op, PhysicalPlanGenerator &planner,
                                                          BoundMergeIntoAction &action, PhysicalOperator &child_plan) {
	auto result = std::make_unique<MergeIntoOperator>();

	result->action_type = action.action_type;
	result->condition = std::move(action.condition);
	std::vector<std::unique_ptr<BoundConstraint>> bound_constraints;
	bound_constraints.reserve(op.bound_constraints.size());
	for (auto &constraint : op.bound_constraints) {
		bound_constraints.push_back(constraint->Copy());
	}
	auto return_types = op.types;

	switch (action.action_type) {
	case MergeActionType::MERGE_UPDATE: {
		if (action.columns.empty()) {
			// not updating any columns
			result->action_type = MergeActionType::MERGE_DO_NOTHING;
			break;
		}
		LogicalUpdate update(op.table);
		irs::containers::ReserveMore(update.bound_defaults, op.bound_defaults.size());
		for (auto &def : op.bound_defaults) {
			update.bound_defaults.push_back(def->Copy());
		}
		update.bound_constraints = std::move(bound_constraints);
		update.expressions = std::move(action.expressions);
		update.columns = std::move(action.columns);
		update.update_is_del_and_insert = action.update_is_del_and_insert;
		update.update_column_count = action.update_column_count;
		result->op = catalog.PlanUpdate(context, planner, update, child_plan);
		auto &pg_update = result->op->Cast<PostgresUpdate>();
		pg_update.keep_copy_alive = false;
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
		irs::containers::ReserveMore(insert_op.bound_defaults, op.bound_defaults.size());
		for (auto &def : op.bound_defaults) {
			insert_op.bound_defaults.push_back(def->Copy());
		}
		result->op = catalog.PlanInsert(context, planner, insert_op, child_plan);
		// MERGE cannot keep the copy alive because we can interleave with other operations
		auto &pg_insert = result->op->Cast<PostgresInsert>();
		pg_insert.keep_copy_alive = false;
		pg_insert.OmitDefaults(action.expressions);
		std::erase_if(action.expressions, [](const auto &expr) {
			return expr->GetExpressionClass() == ExpressionClass::BOUND_DEFAULT;
		});
		result->expressions = std::move(action.expressions);
		break;
	}
	case MergeActionType::MERGE_ERROR:
		result->expressions = std::move(action.expressions);
		break;
	case MergeActionType::MERGE_DO_NOTHING:
		break;
	default:
		throw InternalException("Unsupported merge action");
	}
	return result;
}

// TODO: consider using generic PlanMergeInto from the base class
PhysicalOperator &PostgresCatalog::PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
                                                 LogicalMergeInto &op, PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw NotImplementedException("RETURNING is not implemented for Postgres yet");
	}
	std::map<MergeActionCondition, std::vector<std::unique_ptr<MergeIntoOperator>>> actions;

	// plan the merge into clauses
	// disable parallelism when we have multiple operations
	idx_t append_count = 0;
	for (auto &entry : op.actions) {
		std::vector<std::unique_ptr<MergeIntoOperator>> planned_actions;
		planned_actions.reserve(entry.second.size());
		for (auto &action : entry.second) {
			if (action->action_type == MergeActionType::MERGE_INSERT ||
			    action->action_type == MergeActionType::MERGE_UPDATE ||
			    action->action_type == MergeActionType::MERGE_DELETE) {
				append_count++;
			}
			planned_actions.push_back(PostgresPlanMergeIntoAction(*this, context, op, planner, *action, plan));
		}
		actions.emplace(entry.first, std::move(planned_actions));
	}

	bool parallel = false; // append_count <= 1 && !op.return_chunk;
	// multiple operators appending to the same table cannot run concurrently - run their actions one after the other
	bool serialize_actions = append_count > 1;

	return planner.Make<PhysicalMergeInto>(op.types, plan, std::move(actions), op.row_id_start, op.source_marker,
	                                       parallel, op.return_chunk, serialize_actions);
}

} // namespace duckdb
