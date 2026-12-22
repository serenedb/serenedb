#include "server/remote/postgres/storage/type_entry.hpp"
#include "server/catalog/catalog.hpp"
#include "server/catalog/entry/schema.hpp"

namespace duckdb {

PostgresTypeEntry::PostgresTypeEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTypeInfo &info,
                                     PostgresType postgres_type_p)
    : TypeCatalogEntry(catalog, schema, info), postgres_type(std::move(postgres_type_p)) {
}

} // namespace duckdb
