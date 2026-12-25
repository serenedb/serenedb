#include "iresearch/planner/operator/logical_delete.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

LogicalDelete::LogicalDelete(TableCatalogEntry &table, TableIndex table_index)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DELETE), table(table), table_index(table_index),
      return_chunk(false) {
}

LogicalDelete::LogicalDelete(ClientContext &context, const std::unique_ptr<CreateInfo> &table_info)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DELETE),
      table(Catalog::GetEntry<TableCatalogEntry>(context, table_info->GetQualifiedName())) {
	auto binder = Binder::CreateBinder(context);
	bound_constraints = binder->BindConstraints(table);
}

idx_t LogicalDelete::EstimateCardinality(ClientContext &context) {
	return return_chunk ? LogicalOperator::EstimateCardinality(context) : 1;
}

std::vector<TableIndex> LogicalDelete::GetTableIndex() const {
	return std::vector<TableIndex> {table_index};
}

std::vector<ColumnBinding> LogicalDelete::GetColumnBindings() {
	if (return_chunk) {
		// Include table columns + virtual columns (e.g., rowid)
		return GenerateColumnBindings(table_index, table.GetTypes().size() + returning_virtual_columns.size());
	}
	return {ColumnBinding(table_index, ProjectionIndex(0))};
}

void LogicalDelete::ResolveTypes() {
	if (return_chunk) {
		types = table.GetTypes();
		// Add virtual columns (e.g., rowid)
		auto virtual_columns = table.GetVirtualColumns();
		for (auto column_id : returning_virtual_columns) {
			auto entry = virtual_columns.find(column_id);
			D_ASSERT(entry != virtual_columns.end());
			types.push_back(entry->second.type);
		}
	} else {
		types.emplace_back(LogicalType::BIGINT);
	}
}

std::string LogicalDelete::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

} // namespace duckdb
