#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_merge_into.hpp"

namespace duckdb {

PhysicalOperator &IcebergCatalog::PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalMergeInto &op, PhysicalOperator &plan) {
	// Iceberg writes a deletion file per data file, so it can apply at most one UPDATE/DELETE to a given row
	idx_t update_delete_count = 0;
	for (auto &entry : op.actions) {
		for (auto &action : entry.second) {
			if (action->action_type == MergeActionType::MERGE_UPDATE ||
			    action->action_type == MergeActionType::MERGE_DELETE) {
				update_delete_count++;
			}
		}
	}
	if (update_delete_count > 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("MERGE INTO with Iceberg only supports a single UPDATE/DELETE action currently"));
	}
	auto &irc_transaction = IcebergTransaction::Get(context, *this);
	// an insert-only MERGE writes no delete files
	if (update_delete_count > 0) {
		auto &table_entry = op.table.Cast<IcebergTableSchemaVersion>();
		auto &updated_table = irc_transaction.GetOrCreateAlter().GetOrInitializeTable(table_entry.table_info);
		VerifyMergeOnRead(updated_table.table_metadata, table_entry.name.GetIdentifierName(), WRITE_MERGE_MODE);
	}
	irc_transaction.planning_merge_into = true;
	try {
		auto &result = Catalog::PlanMergeInto(context, planner, op, plan);
		irc_transaction.planning_merge_into = false;
		return result;
	} catch (...) {
		irc_transaction.planning_merge_into = false;
		throw;
	}
}

} // namespace duckdb
