#include "iresearch/function/table/catalog_listing.hpp"

namespace duckdb {
namespace {

constexpr std::tuple SCHEMA_COLUMNS {
    Col {"oid", listed::SCHEMA_OID},
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"comment", listed::COMMENT},
    Col {"tags", listed::TAGS},
    Col {"internal", listed::INTERNAL},
    Col {"sql", [](auto &) { return std::optional<std::string_view> {}; }},
    Col {"parent_schema",
         [](auto &row) {
	         auto &parent = row.entry.GetSchemaInfo()->parent;
	         return parent ? std::optional {parent->Name()} : std::nullopt;
         }},
    Col {"parent_schema_oid",
         [](auto &row) {
	         auto &parent = row.entry.GetSchemaInfo()->parent;
	         return parent ? std::optional<idx_t> {parent->oid} : std::nullopt;
         }},
};

ListedRows<ListedEntry<SchemaCatalogEntry>> ListSchemas(ClientContext &context, TableFunctionInitInput &input) {
	std::vector<ListedEntry<SchemaCatalogEntry>> rows;
	for (SchemaCatalogEntry &schema : ListedSchemas(context, input, {})) {
		rows.emplace_back(schema, schema);
	}
	return rows;
}

} // namespace

void DuckDBSchemasFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<SCHEMA_COLUMNS, ListSchemas>("sdb_schemas"));
}

} // namespace duckdb
