#include "iresearch/planner/operator/logical_create_index.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/function/function_serialization.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalCreateIndex::LogicalCreateIndex(std::unique_ptr<CreateIndexInfo> info_p, std::vector<std::unique_ptr<Expression>> expressions_p,
                                       CatalogEntry &target_p, std::unique_ptr<AlterTableInfo> alter_table_info)
    : LogicalOperator(LogicalOperatorType::LOGICAL_CREATE_INDEX), info(std::move(info_p)), table(target_p),
      alter_table_info(std::move(alter_table_info)) {
	for (auto &expr : expressions_p) {
		unbound_expressions.push_back(expr->Copy());
	}
	expressions = std::move(expressions_p);

	if (info->column_ids.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
		                ERR_MSG("CREATE INDEX does not refer to any columns in the base table!"));
	}
}

LogicalCreateIndex::LogicalCreateIndex(ClientContext &context, std::unique_ptr<CreateInfo> info_p,
                                       std::vector<std::unique_ptr<Expression>> expressions_p,
                                       std::unique_ptr<ParseInfo> alter_table_info)
    : LogicalOperator(LogicalOperatorType::LOGICAL_CREATE_INDEX),
      info(irs::utils::downCast<CreateIndexInfo>(std::move(info_p))), table(BindTable(context, *info)),
      alter_table_info(irs::utils::downCast<AlterTableInfo>(std::move(alter_table_info))) {
	for (auto &expr : expressions_p) {
		unbound_expressions.push_back(expr->Copy());
	}
	expressions = std::move(expressions_p);
}

void LogicalCreateIndex::ResolveTypes() {
	types.emplace_back(LogicalType::BIGINT);
}

CatalogEntry &LogicalCreateIndex::BindTable(ClientContext &context, CreateIndexInfo &info_p) {
	// the table lives in the same (possibly nested) schema as the index
	auto name = info_p.GetQualifiedName().WithName(info_p.table);
	// Tables first; fall through to views (only some catalogs index those).
	auto entry = Catalog::GetEntry<TableCatalogEntry>(context, name, OnEntryNotFound::RETURN_NULL);
	if (entry) {
		return *entry;
	}
	return Catalog::GetEntry<ViewCatalogEntry>(context, name);
}

} // namespace duckdb
