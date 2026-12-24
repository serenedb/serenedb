#include "iresearch/postgres/storage/postgres_index_set.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include <span>

#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"

#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/storage/postgres_index_entry.hpp"
#include "iresearch/postgres/storage/postgres_schema_entry.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"

namespace duckdb {

PostgresIndexSet::PostgresIndexSet(PostgresSchemaEntry &schema, std::unique_ptr<PostgresResultSlice> index_result_p)
    : PostgresInSchemaSet(schema, !index_result_p), index_result(std::move(index_result_p)) {
}

std::string PostgresIndexSet::GetInitializeQuery(const std::vector<std::string> &schemas, std::string_view index_name) {
	constexpr std::string_view base_query = R"(
SELECT pg_namespace.oid, tablename, indexname, indexdef, contype
FROM pg_indexes
JOIN pg_namespace ON (schemaname=nspname)
LEFT JOIN pg_constraint ON (connamespace=pg_namespace.oid AND conname=indexname AND contype IN ('p', 'u', 'x'))
${CONDITION}
ORDER BY pg_namespace.oid;
)";
	const bool has_schemas = !schemas.empty();
	const bool has_index = has_schemas && !index_name.empty();
	const auto condition =
	    absl::StrCat(has_schemas ? "WHERE pg_namespace.nspname IN (" : "",
	                 has_schemas ? PostgresUtils::WriteLiteralsCommaSeparated(schemas) : "", has_schemas ? ")" : "",
	                 has_index ? " AND indexname=" : "", has_index ? PostgresUtils::WriteLiteral(index_name) : "");
	return absl::StrReplaceAll(base_query, {{"${CONDITION}", condition}});
}

optional_ptr<CatalogEntry> PostgresIndexSet::CreateIndexEntry(PostgresTransaction &transaction, PostgresResult &result,
                                                              idx_t row) {
	auto table_name = result.GetString(row, 1);
	auto index_name = result.GetString(row, 2);
	const bool backs_constraint = !result.IsNull(row, 4);
	CreateIndexInfo info;
	info.sql = result.GetString(row, 3);
	info.constraint_type = [&] {
		if (backs_constraint && result.GetString(row, 4) == "p") {
			return IndexConstraintType::PRIMARY;
		}
		return info.sql.starts_with("CREATE UNIQUE ") ? IndexConstraintType::UNIQUE : IndexConstraintType::NONE;
	}();
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), schema.name, info.GetQualifiedName().Name()));
	info.table = Identifier(table_name);
	info.SetIndexName(Identifier(index_name));
	auto index_entry = std::make_shared<PostgresIndexEntry>(catalog, schema, info, table_name);
	index_entry->backs_constraint = backs_constraint;
	return CreateEntry(transaction, std::move(index_entry));
}

void PostgresIndexSet::LoadEntries(ClientContext &context, PostgresTransaction &transaction) {
	if (index_result) {
		auto &result = index_result->GetResult();
		for (idx_t row = index_result->start; row < index_result->end; row++) {
			CreateIndexEntry(transaction, result, row);
		}
		index_result.reset();
		return;
	}
	if (PostgresUtils::UseInformationSchemaIntrospection(context)) {
		return;
	}
	auto result = transaction.Query(GetInitializeQuery({schema.name.GetIdentifierName()}));
	if (!result) {
		return;
	}
	auto rows = result->Count();
	for (idx_t row = 0; row < rows; row++) {
		CreateIndexEntry(transaction, *result, row);
	}
}

optional_ptr<CatalogEntry> PostgresIndexSet::ReloadEntry(PostgresTransaction &transaction, const std::string &index_name) {
	if (PostgresUtils::UseInformationSchemaIntrospection(*transaction.GetContext())) {
		return nullptr;
	}
	auto result = transaction.Query(GetInitializeQuery({schema.name.GetIdentifierName()}, index_name));
	if (!result || result->Count() == 0) {
		return nullptr;
	}
	return CreateIndexEntry(transaction, *result, 0);
}

void PGUnqualifyColumnReferences(ParsedExpression &expr) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		auto name = std::move(colref.ColumnNamesMutable().back());
		colref.ColumnNamesMutable() = {std::move(name)};
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(expr, PGUnqualifyColumnReferences);
}

namespace {

std::string PGIndexKeysToSQL(const CreateIndexInfo &info) {
	auto keys = info.ExpressionsToList();
	auto key_count = keys.size();
	while (key_count > 0 && info.IsIncludedColumn(key_count - 1)) {
		key_count--;
	}
	keys.resize(key_count);
	const auto included = std::span(info.parsed_expressions).subspan(key_count);
	return absl::StrCat("(", absl::StrJoin(keys, ", "), ")", included.empty() ? "" : " INCLUDE (",
	                    absl::StrJoin(included, ", ", ToStringFormatter()), included.empty() ? "" : ")");
}

} // namespace

std::string PGGetCreateIndexSQL(CreateIndexInfo &info, TableCatalogEntry &tbl) {
	for (auto &expression : info.parsed_expressions) {
		PGUnqualifyColumnReferences(*expression);
	}
	if (info.where_clause) {
		PGUnqualifyColumnReferences(*info.where_clause);
	}
	const bool has_method = !absl::EqualsIgnoreCase(info.index_type, "art");
	const auto options = info.OptionsToString();
	const auto &tablespace = info.tablespace;
	return absl::StrCat(
	    "CREATE", info.constraint_type == IndexConstraintType::UNIQUE ? " UNIQUE" : "", " INDEX ",
	    PostgresUtils::QuotePostgresIdentifier(info.GetIndexName().GetIdentifierName()), " ON ",
	    PostgresUtils::QuotePostgresIdentifier(tbl.ParentSchemaName().GetIdentifierName()), ".",
	    PostgresUtils::QuotePostgresIdentifier(tbl.name.GetIdentifierName()), has_method ? " USING " : " ",
	    has_method ? PostgresUtils::QuotePostgresIdentifier(info.index_type) : std::string(), PGIndexKeysToSQL(info),
	    options.empty() ? "" : " WITH (", options, options.empty() ? "" : ")", tablespace.empty() ? "" : " TABLESPACE ",
	    tablespace.empty() ? std::string() : PostgresUtils::QuotePostgresIdentifier(tablespace.GetIdentifierName()),
	    info.where_clause ? " WHERE " : "", info.where_clause ? info.where_clause->ToString() : std::string());
}

optional_ptr<CatalogEntry> PostgresIndexSet::CreateIndex(PostgresTransaction &transaction, CreateIndexInfo &info,
                                                         TableCatalogEntry &table) {
	info.sql = PGGetCreateIndexSQL(info, table);
	transaction.Query(info.sql);
	auto index_entry =
	    std::make_shared<PostgresIndexEntry>(schema.ParentCatalog(), schema, info, table.name.GetIdentifierName());
	transaction.StageCatalogChange(*this);
	return CreateEntry(transaction, std::move(index_entry));
}

} // namespace duckdb
