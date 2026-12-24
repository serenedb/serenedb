#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/operator/schema/physical_create_table.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/planner/constraints/bound_check_constraint.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCreateTable &op) {
	const auto &create_info = op.info->base->Cast<CreateTableInfo>();
	auto &schema = op.info->schema;
	auto existing_entry = schema.GetNameHolder(schema.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY,
	                                           create_info.GetTableName());
	bool replace = op.info->Base().on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT;
	if ((!existing_entry || replace) && !op.children.empty() && !create_info.with_no_data) {
		auto &plan = CreatePlan(*op.children[0]);
		return op.schema.catalog.PlanCreateTableAs(context, *this, op, plan);
	}
	return Make<PhysicalCreateTable>(op, op.schema, std::move(op.info), op.estimated_cardinality);
}

} // namespace duckdb
