#include "iresearch/postgres/storage/postgres_index_entry.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/formats/copy_from.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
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

std::unique_ptr<CreateInfo> PostgresIndexEntry::GetCopyInfo(CatalogTransaction transaction) const {
	auto &context = transaction.GetContext();
	const auto result = PostgresTransaction::Get(context, catalog)
	                        .Query(absl::StrCat("SELECT indexdef FROM pg_indexes WHERE schemaname=",
	                                            PostgresUtils::WriteLiteral(ParentSchemaName().GetIdentifierName()),
	                                            " AND indexname=", PostgresUtils::WriteLiteral(name.GetIdentifierName()),
	                                            " AND NOT EXISTS (SELECT 1 FROM pg_constraint JOIN pg_namespace"
	                                            " ON connamespace=pg_namespace.oid WHERE nspname=schemaname"
	                                            " AND conname=indexname AND contype IN ('p', 'u', 'x'))"));
	if (result->Count() == 0) {
		return nullptr;
	}
	const auto definition = result->GetString(0, 0);
	auto info = ParseDefinition(definition);
	const bool has_local_method =
	    info && (info->index_type == "ART" || info->index_type == "btree" || info->index_type == "hash");
	if (!has_local_method || (info->constraint_type == IndexConstraintType::UNIQUE && info->where_clause)) {
		if (auto notices = context.registered_state->Get<CopyNotices>(CopyNotices::NAME)) {
			notices->Notice(absl::StrCat("index \"", name.GetIdentifierName(),
			                             "\" is not copied because SereneDB cannot create it: ", definition, ";"));
		}
		return nullptr;
	}
	info->SetQualifiedName(GetQualifiedName(name));
	info->table = GetTableName();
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
