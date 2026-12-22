//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_type_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/catalog/entry/type.hpp"
#include "server/catalog/catalog.hpp"
#include "server/catalog/entry/schema.hpp"
#include "server/parser/parsed_data/create_type_info.hpp"
#include "server/remote/postgres/utils.hpp"

namespace duckdb {

class PostgresTypeEntry : public TypeCatalogEntry {
public:
	PostgresTypeEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTypeInfo &info, PostgresType postgres_type);

	PostgresType postgres_type;
};

} // namespace duckdb
