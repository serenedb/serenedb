#include "iresearch/postgres/storage/postgres_schema_set.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"

#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include <memory>

#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/storage/postgres_index_set.hpp"
#include "iresearch/postgres/storage/postgres_table_set.hpp"
#include "iresearch/postgres/storage/postgres_type_set.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/storage/postgres_table_set.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"

namespace duckdb {

PostgresSchemaSet::PostgresSchemaSet(Catalog &catalog, std::vector<std::string> schemas_to_load_p)
    : PostgresCatalogSet(catalog, false), schemas_to_load(std::move(schemas_to_load_p)) {
}

std::vector<std::unique_ptr<PostgresResultSlice>> SliceResult(PostgresResult &schemas, std::unique_ptr<PostgresResult> to_slice_ptr) {
	auto shared_result = std::shared_ptr<PostgresResult>(to_slice_ptr.release());
	auto &to_slice = *shared_result;

	std::vector<std::unique_ptr<PostgresResultSlice>> result;
	result.reserve(schemas.Count());
	idx_t current_offset = 0;
	for (idx_t schema_idx = 0; schema_idx < schemas.Count(); schema_idx++) {
		auto oid = schemas.GetInt64(schema_idx, 0);
		idx_t start = current_offset;
		for (; current_offset < to_slice.Count(); current_offset++) {
			auto current_oid = to_slice.GetInt64(current_offset, 0);
			if (current_oid != oid) {
				break;
			}
		}
		result.push_back(std::make_unique<PostgresResultSlice>(shared_result, start, current_offset));
	}
	return result;
}

// Variant of SliceResult
// uses field name instead of an integer oid.
// Used by the information_schema introspection path where namespace oids are'nt available.
static std::vector<std::unique_ptr<PostgresResultSlice>> SliceResultByName(PostgresResult &schemas,
                                                                 std::unique_ptr<PostgresResult> to_slice_ptr) {
	auto shared_result = std::shared_ptr<PostgresResult>(to_slice_ptr.release());
	auto &to_slice = *shared_result;

	std::vector<std::unique_ptr<PostgresResultSlice>> result;
	result.reserve(schemas.Count());
	idx_t current_offset = 0;
	for (idx_t schema_idx = 0; schema_idx < schemas.Count(); schema_idx++) {
		auto name = schemas.GetString(schema_idx, 0);
		idx_t start = current_offset;
		for (; current_offset < to_slice.Count(); current_offset++) {
			if (to_slice.GetStringRef(current_offset, 0).AsView() != name) {
				break;
			}
		}
		result.push_back(std::make_unique<PostgresResultSlice>(shared_result, start, current_offset));
	}
	return result;
}

std::string PostgresSchemaSet::GetInitializeQuery(const std::vector<std::string> &schemas) {
	constexpr std::string_view base_query = R"(
SELECT oid, nspname
FROM pg_namespace
${CONDITION}
ORDER BY oid;
)";
	const auto condition =
	    schemas.empty()
	        ? std::string()
	        : absl::StrCat("WHERE pg_namespace.nspname IN (", PostgresUtils::WriteLiteralsCommaSeparated(schemas), ")");
	return absl::StrReplaceAll(base_query, {{"${CONDITION}", condition}});
}

std::string PostgresSchemaSet::GetInitializeQueryInformationSchema(const std::vector<std::string> &schemas) {
	constexpr std::string_view base_query = R"(
SELECT schema_name
FROM information_schema.schemata
WHERE schema_name NOT IN ('information_schema', 'pg_catalog', 'pg_toast')
${CONDITION}
ORDER BY schema_name;
)";
	const auto condition =
	    schemas.empty() ? std::string()
	                    : absl::StrCat("AND schema_name IN (", PostgresUtils::WriteLiteralsCommaSeparated(schemas), ")");
	return absl::StrReplaceAll(base_query, {{"${CONDITION}", condition}});
}

void PostgresSchemaSet::LoadEntriesInformationSchema(ClientContext &context, PostgresTransaction &transaction) {
	std::string schema_query = GetInitializeQueryInformationSchema(schemas_to_load);
	std::string tables_query = PostgresTableSet::GetInitializeQueryInformationSchema(schemas_to_load);
	// Reading enums, composite types and indexes differs across DBs that emulate PG
	// choice to either return those empty or have vendor specific queries for each.
	// empty for now
	constexpr std::string_view enum_types_query = "SELECT NULL, NULL, NULL, NULL LIMIT 0;\n";
	constexpr std::string_view composite_types_query = "SELECT NULL, NULL, NULL, NULL, NULL LIMIT 0;\n";
	constexpr std::string_view index_query = "SELECT NULL, NULL, NULL LIMIT 0;\n";

	auto full_query = absl::StrCat(schema_query, tables_query, enum_types_query, composite_types_query, index_query);

	auto results = transaction.ExecuteQueries(context, full_query);
	auto result = std::move(results[0]);
	results.erase(results.begin());
	auto rows = result->Count();

	auto tables = SliceResultByName(*result, std::move(results[0]));
	auto enums = SliceResultByName(*result, std::move(results[1]));
	auto composite_types = SliceResultByName(*result, std::move(results[2]));
	auto indexes = SliceResultByName(*result, std::move(results[3]));
	for (idx_t row = 0; row < rows; row++) {
		auto schema_name = result->GetString(row, 0);
		CreateSchemaInfo info;
		info.SetSchema(Identifier(schema_name));
		info.internal = PostgresSchemaEntry::SchemaIsInternal(schema_name);
		auto schema = std::make_shared<PostgresSchemaEntry>(catalog, info, std::move(tables[row]), std::move(enums[row]),
		                                                   std::move(composite_types[row]), std::move(indexes[row]));
		CreateEntry(transaction, std::move(schema));
	}
}

void PostgresSchemaSet::LoadEntries(ClientContext &context, PostgresTransaction &transaction) {
	if (PostgresUtils::UseInformationSchemaIntrospection(context)) {
		LoadEntriesInformationSchema(context, transaction);
		return;
	}
	auto &pg_catalog = catalog.Cast<PostgresCatalog>();
	auto pg_version = pg_catalog.GetPostgresVersion();
	std::string schema_query = PostgresSchemaSet::GetInitializeQuery(schemas_to_load);
	std::string tables_query = PostgresTableSet::GetInitializeQuery(schemas_to_load);
	std::string enum_types_query = PostgresTypeSet::GetInitializeEnumsQuery(pg_version, schemas_to_load);
	std::string composite_types_query = PostgresTypeSet::GetInitializeCompositesQuery(schemas_to_load);
	std::string index_query = PostgresIndexSet::GetInitializeQuery(schemas_to_load);

	auto full_query = absl::StrCat(schema_query, tables_query, enum_types_query, composite_types_query, index_query);

	auto results = transaction.ExecuteQueries(context, full_query);
	auto result = std::move(results[0]);
	results.erase(results.begin());
	auto rows = result->Count();

	auto tables = SliceResult(*result, std::move(results[0]));
	auto enums = SliceResult(*result, std::move(results[1]));
	auto composite_types = SliceResult(*result, std::move(results[2]));
	auto indexes = SliceResult(*result, std::move(results[3]));
	for (idx_t row = 0; row < rows; row++) {
		auto oid = result->GetInt64(row, 0);
		auto schema_name = result->GetString(row, 1);
		CreateSchemaInfo info;
		info.SetQualifiedName(
		    QualifiedName(info.GetQualifiedName().Catalog(), Identifier(schema_name), info.GetQualifiedName().Name()));
		info.internal = PostgresSchemaEntry::SchemaIsInternal(schema_name);
		auto schema = std::make_shared<PostgresSchemaEntry>(catalog, info, std::move(tables[row]), std::move(enums[row]),
		                                                   std::move(composite_types[row]), std::move(indexes[row]));
		CreateEntry(transaction, std::move(schema));
	}
}

optional_ptr<CatalogEntry> PostgresSchemaSet::CreateSchema(PostgresTransaction &transaction, CreateSchemaInfo &info) {
	transaction.Query(absl::StrCat("CREATE SCHEMA ",
	                               info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? " IF NOT EXISTS" : "",
	                               PostgresUtils::WriteIdentifier(info.GetQualifiedName().Schema().GetIdentifierName())));
	auto info_copy = info.Copy();
	info.internal = PostgresSchemaEntry::SchemaIsInternal(info_copy->GetQualifiedName().Schema().GetIdentifierName());
	auto schema_entry = std::make_shared<PostgresSchemaEntry>(catalog, info_copy->Cast<CreateSchemaInfo>());
	transaction.StageCatalogChange(*this);
	return CreateEntry(transaction, std::move(schema_entry));
}

optional_ptr<CatalogEntry> PostgresSchemaSet::ReloadEntry(PostgresTransaction &transaction, const std::string &schema_name) {
	if (!schemas_to_load.empty() && !absl::c_linear_search(schemas_to_load, schema_name)) {
		return nullptr;
	}
	auto information_schema = PostgresUtils::UseInformationSchemaIntrospection(*transaction.GetContext());
	auto query =
	    information_schema ? GetInitializeQueryInformationSchema({schema_name}) : GetInitializeQuery({schema_name});
	auto result = transaction.Query(query);
	if (!result || result->Count() == 0) {
		return nullptr;
	}
	CreateSchemaInfo info;
	auto reloaded_schema_name = result->GetString(0, information_schema ? 0 : 1);
	info.SetSchema(Identifier(reloaded_schema_name));
	info.internal = PostgresSchemaEntry::SchemaIsInternal(reloaded_schema_name);
	auto schema_entry = std::make_shared<PostgresSchemaEntry>(catalog, info);
	schema_entry->MarkChildrenUnloaded();
	return CreateEntry(transaction, std::move(schema_entry));
}

} // namespace duckdb
