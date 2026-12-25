#include "iresearch/planner/operator/logical_create_table.hpp"

#include "iresearch/planner/binder.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalCreateTable::LogicalCreateTable(SchemaCatalogEntry &schema, std::unique_ptr<BoundCreateTableInfo> info)
    : LogicalOperator(LogicalOperatorType::LOGICAL_CREATE_TABLE), schema(schema), info(std::move(info)) {
}

// resolve the (possibly nested) schema [catalog, schema_path..., name] the table will be created in
static SchemaCatalogEntry &ResolveCreateSchema(ClientContext &context, CreateInfo &info) {
	auto &path = info.GetQualifiedName().Path();
	std::vector<Identifier> schema_path(path.begin() + 1, path.end() - 1);
	return *Catalog::GetSchema(context, path.front(), schema_path, OnEntryNotFound::THROW_EXCEPTION);
}

LogicalCreateTable::LogicalCreateTable(ClientContext &context, std::unique_ptr<CreateInfo> unbound_info)
    : LogicalOperator(LogicalOperatorType::LOGICAL_CREATE_TABLE), schema(ResolveCreateSchema(context, *unbound_info)) {
	D_ASSERT(unbound_info->type == CatalogType::TABLE_ENTRY);
	auto binder = Binder::CreateBinder(context);
	info = binder->BindCreateTableInfo(irs::utils::downCast<CreateTableInfo>(std::move(unbound_info)));
}

idx_t LogicalCreateTable::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalCreateTable::ResolveTypes() {
	types.emplace_back(LogicalType::BIGINT);
}

} // namespace duckdb
