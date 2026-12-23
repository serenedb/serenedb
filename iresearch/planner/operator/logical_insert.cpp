#include "iresearch/planner/operator/logical_insert.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

LogicalInsert::LogicalInsert(TableCatalogEntry &table, TableIndex table_index)
    : LogicalOperator(LogicalOperatorType::LOGICAL_INSERT), table(table), table_index(table_index),
      return_chunk(false) {
}

LogicalInsert::LogicalInsert(ClientContext &context, const std::unique_ptr<CreateInfo> table_info)
    : LogicalOperator(LogicalOperatorType::LOGICAL_INSERT),
      table(Catalog::GetEntry<TableCatalogEntry>(context, table_info->GetQualifiedName())) {
	auto binder = Binder::CreateBinder(context);
	bound_constraints = binder->BindConstraints(table);
}

idx_t LogicalInsert::EstimateCardinality(ClientContext &context) {
	return return_chunk ? LogicalOperator::EstimateCardinality(context) : 1;
}

std::vector<TableIndex> LogicalInsert::GetTableIndex() const {
	return std::vector<TableIndex> {table_index};
}

std::vector<ColumnBinding> LogicalInsert::GetColumnBindings() {
	if (return_chunk) {
		return GenerateColumnBindings(table_index, returned.size());
	}
	return {ColumnBinding(table_index, ProjectionIndex(0))};
}

void LogicalInsert::ResolveTypes() {
	if (return_chunk) {
		for (auto &column : returned) {
			types.push_back(column.IsVirtualColumn() ? LogicalType::VARCHAR
			                                         : table.GetColumn(LogicalIndex(column.GetPrimaryIndex())).Type());
		}
	} else {
		types.emplace_back(LogicalType::BIGINT);
	}
}

std::string LogicalInsert::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

} // namespace duckdb
