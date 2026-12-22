#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/storage/table_storage_info.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {
namespace {

struct ListedTable {
	ListedTable(ClientContext &context, SchemaCatalogEntry &schema, TableCatalogEntry &table)
	    : schema(schema), entry(table), storage_info(table.GetStorageInfo(context)) {
		auto info = table.GetInfo();
		info->StripCatalogQualification();
		sql = info->ToString();
	}

	SchemaCatalogEntry &schema;
	TableCatalogEntry &entry;
	TableStorageInfo storage_info;
	std::string sql;
};

constexpr std::tuple TABLE_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"table_name", listed::NAME},
    Col {"table_oid", listed::OID},
    Col {"comment", listed::COMMENT},
    Col {"tags", listed::TAGS},
    Col {"internal", listed::INTERNAL},
    Col {"temporary", listed::TEMPORARY},
    Col {"has_primary_key", [](auto &row) { return row.entry.HasPrimaryKey(); }},
    Col {"estimated_size", [](auto &row) { return row.storage_info.cardinality; }},
    Col {"column_count", [](auto &row) { return row.entry.GetColumns().LogicalColumnCount(); }},
    Col {"index_count", [](auto &row) { return row.storage_info.index_info.size(); }},
    Col {"check_constraint_count",
         [](auto &row) {
	         return absl::c_count_if(row.entry.GetConstraints(),
	                                 [](auto &constraint) { return constraint->type == ConstraintType::CHECK; });
         }},
    Col {"sql", &ListedTable::sql},
};

ListedRows<ListedTable> ListTables(ClientContext &context, TableFunctionInitInput &input) {
	std::vector<ListedTable> rows;
	for (SchemaCatalogEntry &schema : ListedSchemas(context, input, {CatalogType::TABLE_ENTRY})) {
		ScanListed<TableCatalogEntry>(context, schema,
		                              [&](TableCatalogEntry &table) { rows.emplace_back(context, schema, table); });
	}
	return rows;
}

} // namespace

void DuckDBTablesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<TABLE_COLUMNS, ListTables>("sdb_tables"));
}

} // namespace duckdb
