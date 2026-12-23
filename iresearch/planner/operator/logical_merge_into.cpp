#include "iresearch/planner/operator/logical_merge_into.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/planner/binder.hpp"

namespace duckdb {

LogicalMergeInto::LogicalMergeInto(TableCatalogEntry &table)
    : LogicalOperator(LogicalOperatorType::LOGICAL_MERGE_INTO), table(table) {
}

LogicalMergeInto::LogicalMergeInto(ClientContext &context, const std::unique_ptr<CreateInfo> &table_info)
    : LogicalOperator(LogicalOperatorType::LOGICAL_MERGE_INTO),
      table(Catalog::GetEntry<TableCatalogEntry>(context, table_info->GetQualifiedName())) {
	auto binder = Binder::CreateBinder(context);
	bound_constraints = binder->BindConstraints(table);
	generated_columns = binder->BindStoredGeneratedColumns(table);
}

idx_t LogicalMergeInto::EstimateCardinality(ClientContext &context) {
	return return_chunk ? LogicalOperator::EstimateCardinality(context) : 1;
}

std::vector<TableIndex> LogicalMergeInto::GetTableIndex() const {
	return std::vector<TableIndex> {table_index};
}

std::vector<ColumnBinding> LogicalMergeInto::GetColumnBindings() {
	if (return_chunk) {
		return GenerateColumnBindings(table_index, table.GetTypes().size() + 1);
	}
	return {ColumnBinding(TableIndex(0), ProjectionIndex(0))};
}

void LogicalMergeInto::ResolveTypes() {
	if (return_chunk) {
		types = table.GetTypes();
		types.push_back(LogicalType::VARCHAR);
	} else {
		types.emplace_back(LogicalType::BIGINT);
	}
}

} // namespace duckdb
