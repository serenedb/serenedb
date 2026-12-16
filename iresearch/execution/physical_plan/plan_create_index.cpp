#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/execution/index/index_type.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/planner/operator/logical_create_index.hpp"
#include "iresearch/execution/operator/scan/physical_dummy_scan.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCreateIndex &op) {
	// op.table is either a table or a view
	auto &schema = op.table.ParentSchema(context);
	auto entry =
	    schema.GetNameHolder(schema.GetCatalogTransaction(context), CatalogType::INDEX_ENTRY, op.info->GetIndexName());
	if (entry) {
		if (op.info->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			return Make<PhysicalDummyScan>(op.types, op.estimated_cardinality);
		}
		if (op.info->on_conflict != OnCreateConflict::REPLACE_ON_CONFLICT) {
			THROW_SQL_ERROR_FROM_DATA(EntryAlreadyExistsError(entry->type, op.info->GetIndexName()));
		}
		if (entry->type != CatalogType::INDEX_ENTRY) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
			                ERR_MSG("Existing object ", SQLQuotedIdentifier::ToString(op.info->GetIndexName()),
			                        " is of type ", CatalogTypeToString(entry->type), ", trying to replace with type ",
			                        CatalogTypeToString(CatalogType::INDEX_ENTRY)));
		}
	}

	// Ensure that all expressions contain valid scalar functions.
	// E.g., get_current_timestamp(), random(), and sequence values cannot be index keys.
	for (idx_t i = 0; i < op.unbound_expressions.size(); i++) {
		auto &expr = op.unbound_expressions[i];
		if (!expr->IsConsistent()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
			                ERR_MSG("Index keys cannot contain expressions with side effects."));
		}
	}

	// If we get here and the index type is not valid index type, we throw an exception.
	const auto index_type = FindIndexType(op.info->index_type);
	if (!index_type) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG("Unknown index type: ", op.info->index_type));
	}

	// Add a dependency for the entire table on which we create the index.
	dependencies.AddDependency(op.table);
	D_ASSERT(op.info->scan_types.size() - 1 <= op.info->names.size());
	D_ASSERT(op.info->scan_types.size() - 1 <= op.info->column_ids.size());

	D_ASSERT(op.children.size() == 1);
	auto &scan = CreatePlan(*op.children[0]);

	PlanIndexInput input(context, op, *this, scan, index_type->index_info);
	return index_type->create_plan(input);
}

} // namespace duckdb
