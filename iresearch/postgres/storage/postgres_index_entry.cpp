#include "iresearch/postgres/storage/postgres_index_entry.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

std::unique_ptr<CreateIndexInfo> ParseDefinition(std::string_view sql) {
	auto parser = Parser::GetBuiltinParser();
	try {
		parser.ParseQuery(sql);
	} catch (const Exception &) {
		return nullptr;
	}
	return irs::utils::downCast<CreateIndexInfo>(std::move(parser.statements[0]->Cast<CreateStatement>().info));
}

} // namespace

PostgresIndexEntry::PostgresIndexEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateIndexInfo &info,
                                       std::string table_name_p)
    : IndexCatalogEntry(catalog, schema, info), table_name(std::move(table_name_p)) {
}

std::unique_ptr<CreateInfo> PostgresIndexEntry::GetInfo() const {
	auto info = ParseDefinition(sql);
	if (!info) {
		return IndexCatalogEntry::GetInfo();
	}
	info->SetQualifiedName(GetQualifiedName(name));
	info->table = GetTableName();
	return info;
}

std::string PostgresIndexEntry::ToSQL() const {
	return absl::StrCat(sql, ";");
}

std::unique_ptr<CreateInfo> PostgresIndexEntry::GetCopyInfo(CatalogTransaction transaction) const {
	auto info = irs::utils::downCast<CreateIndexInfo>(GetInfo(transaction));
	const bool has_local_method =
	    info->index_type == "ART" || info->index_type == "btree" || info->index_type == "hash";
	if (!has_local_method || (IsUnique() && info->where_clause)) {
		return nullptr;
	}
	info->index_type = "ART";
	info->options.clear();
	for (idx_t i = 0; i < info->parsed_expressions.size(); i++) {
		if (!info->IsIncludedColumn(i)) {
			info->column_opclasses[i].clear();
			info->column_opclass_options[i].reset();
		}
	}
	return info;
}

Identifier PostgresIndexEntry::GetSchemaName() const {
	return ParentSchemaName();
}

Identifier PostgresIndexEntry::GetTableName() const {
	return Identifier(table_name);
}

} // namespace duckdb
