//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_index_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry/index_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"

namespace duckdb {

class PostgresIndexEntry : public IndexCatalogEntry {
public:
	PostgresIndexEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateIndexInfo &info, std::string table_name);

	std::string table_name;

public:
	using IndexCatalogEntry::GetInfo;
	std::unique_ptr<CreateInfo> GetInfo() const final;
	std::string ToSQL() const final;
	std::unique_ptr<CreateInfo> GetCopyInfo(CatalogTransaction transaction) const final;

	Identifier GetSchemaName() const override;
	Identifier GetTableName() const override;
};

} // namespace duckdb
