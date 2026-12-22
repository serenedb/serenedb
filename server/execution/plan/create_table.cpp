#include "server/catalog/entry/scalar_function.hpp"
#include "server/catalog/entry/schema.hpp"
#include "server/catalog/entry/table.hpp"
#include "server/execution/command/create_table.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/database/config.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "server/parser/parsed_data/create_table_info.hpp"
#include "server/planner/constraints/check.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/create_table.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/catalog/catalog.hpp"

namespace duckdb {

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
