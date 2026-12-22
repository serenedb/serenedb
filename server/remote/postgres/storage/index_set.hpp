//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_index_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/remote/postgres/storage/catalog_set.hpp"
#include "server/session/client_context.hpp"
#include "server/catalog/entry/table.hpp"
#include "server/remote/postgres/storage/index_entry.hpp"

namespace duckdb {
class PostgresSchemaEntry;
class TableCatalogEntry;

class PostgresIndexSet : public PostgresInSchemaSet {
public:
	PostgresIndexSet(PostgresSchemaEntry &schema, std::unique_ptr<PostgresResultSlice> index_result = nullptr);

public:
	static std::string GetInitializeQuery(const std::vector<std::string> &schemas, std::string_view index_name = {});

	optional_ptr<CatalogEntry> CreateIndex(PostgresTransaction &transaction, CreateIndexInfo &info,
	                                       TableCatalogEntry &table);

	optional_ptr<CatalogEntry> ReloadEntry(PostgresTransaction &transaction, const std::string &index_name) override;

protected:
	void LoadEntries(ClientContext &context, PostgresTransaction &transaction) override;
	bool SupportReload() const override {
		return true;
	}

	optional_ptr<CatalogEntry> CreateIndexEntry(PostgresTransaction &transaction, PostgresResult &result, idx_t row);

protected:
	std::unique_ptr<PostgresResultSlice> index_result;
};

} // namespace duckdb
