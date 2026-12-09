#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/duck_catalog.hpp"
#include "iresearch/execution/operator/persistent/physical_batch_insert.hpp"
#include "iresearch/execution/operator/persistent/physical_insert.hpp"
#include "iresearch/execution/operator/schema/physical_create_table.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/planner/constraints/bound_check_constraint.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"

namespace duckdb {

PhysicalOperator &DuckCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                 LogicalCreateTable &op, PhysicalOperator &plan) {
	bool parallel_streaming_insert = !PhysicalPlanGenerator::PreserveInsertionOrder(context, plan);
	bool use_batch_index = PhysicalPlanGenerator::UseBatchIndex(context, plan);
	auto num_threads = TaskScheduler::QueryThreads(context);
	if (!parallel_streaming_insert && use_batch_index) {
		auto &insert = planner.Make<PhysicalBatchInsert>(op, op.schema, std::move(op.info), 0U);
		D_ASSERT(op.children.size() == 1);
		insert.children.push_back(plan);
		return insert;
	}

	auto parallel = parallel_streaming_insert && num_threads > 1;
	auto &insert = planner.Make<PhysicalInsert>(op, op.schema, std::move(op.info), 0U, parallel);
	D_ASSERT(op.children.size() == 1);
	insert.children.push_back(plan);
	return insert;
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCreateTable &op) {
	const auto &create_info = op.info->base->Cast<CreateTableInfo>();
	auto &schema = op.info->schema;
	auto existing_entry = schema.GetNameHolder(schema.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY,
	                                           create_info.GetTableName());
	bool replace = op.info->Base().on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT;
	if ((!existing_entry || replace) && !op.children.empty()) {
		auto &plan = CreatePlan(*op.children[0]);
		return op.schema.catalog.PlanCreateTableAs(context, *this, op, plan);
	}
	return Make<PhysicalCreateTable>(op, op.schema, std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
