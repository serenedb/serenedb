#include "server/remote/postgres/storage/index_entry.hpp"
#include "server/catalog/catalog.hpp"
#include "server/catalog/entry/schema.hpp"

namespace duckdb {

PostgresIndexEntry::PostgresIndexEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateIndexInfo &info,
                                       std::string table_name_p)
    : IndexCatalogEntry(catalog, schema, info), table_name(std::move(table_name_p)) {
}

Identifier PostgresIndexEntry::GetSchemaName() const {
	return ParentSchemaName();
}

Identifier PostgresIndexEntry::GetTableName() const {
	return Identifier(table_name);
}

} // namespace duckdb
