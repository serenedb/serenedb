//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_schema_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/remote/postgres/storage/catalog_set.hpp"
#include "server/session/client_context.hpp"
#include "server/catalog/catalog.hpp"
#include "server/remote/postgres/storage/schema_entry.hpp"

namespace duckdb {
struct CreateSchemaInfo;

class PostgresSchemaSet : public PostgresCatalogSet {
public:
	explicit PostgresSchemaSet(Catalog &catalog, std::vector<std::string> schemas_to_load);

public:
	optional_ptr<CatalogEntry> CreateSchema(PostgresTransaction &transaction, CreateSchemaInfo &info);

	static std::string GetInitializeQuery(const std::vector<std::string> &schemas);
	static std::string GetInitializeQueryInformationSchema(const std::vector<std::string> &schemas);

protected:
	void LoadEntries(ClientContext &context, PostgresTransaction &transaction) override;
	void LoadEntriesInformationSchema(ClientContext &context, PostgresTransaction &transaction);
	bool SupportReload() const override {
		return true;
	}
	optional_ptr<CatalogEntry> ReloadEntry(PostgresTransaction &transaction, const std::string &schema_name) override;

protected:
	//! Schema to load - if empty loads all schemas (default behavior)
	std::vector<std::string> schemas_to_load;
};

} // namespace duckdb
