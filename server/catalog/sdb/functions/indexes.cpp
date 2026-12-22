#include "iresearch/catalog/catalog_entry/index_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"

namespace duckdb {
namespace {

std::string ListIndexExpressions(IndexCatalogEntry &index) {
	std::vector<Value> expressions;
	for (auto &expression : index.GetInfo()->Cast<CreateIndexInfo>().ExpressionsToList()) {
		expressions.emplace_back(expression);
	}
	return Value::LIST(LogicalType::VARCHAR, std::move(expressions)).ToString();
}

struct ListedIndex {
	ListedIndex(ClientContext &context, SchemaCatalogEntry &schema, IndexCatalogEntry &index)
	    : schema(schema), entry(index), expressions(ListIndexExpressions(index)), sql(index.ToSQL()) {
		auto table = index.GetRelation(index.catalog.GetCatalogTransaction(context));
		table_name = table ? table->name : index.GetTableName();
		if (table && table->type == CatalogType::TABLE_ENTRY) {
			table_oid = table->oid;
		}
	}

	SchemaCatalogEntry &schema;
	IndexCatalogEntry &entry;
	Identifier table_name;
	std::optional<idx_t> table_oid;
	std::string expressions;
	std::string sql;
};

constexpr std::tuple INDEX_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"index_name", listed::NAME},
    Col {"index_oid", listed::OID},
    Col {"table_name", &ListedIndex::table_name},
    Col {"table_oid", &ListedIndex::table_oid},
    Col {"comment", listed::COMMENT},
    Col {"tags", listed::TAGS},
    Col {"is_unique", [](auto &row) { return row.entry.IsUnique(); }},
    Col {"is_primary", [](auto &row) { return row.entry.IsPrimary(); }},
    Col {"expressions", &ListedIndex::expressions},
    Col {"sql", [](auto &row) { return NonEmptyText(row.sql); }},
};

ListedRows<ListedIndex> ListIndexes(ClientContext &context, TableFunctionInitInput &input) {
	std::vector<ListedIndex> rows;
	for (SchemaCatalogEntry &schema : ListedSchemas(context, input, {CatalogType::INDEX_ENTRY})) {
		ScanListed<IndexCatalogEntry>(context, schema,
		                              [&](IndexCatalogEntry &index) { rows.emplace_back(context, schema, index); });
	}
	return rows;
}

} // namespace

void DuckDBIndexesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<INDEX_COLUMNS, ListIndexes>("sdb_indexes"));
}

} // namespace duckdb
