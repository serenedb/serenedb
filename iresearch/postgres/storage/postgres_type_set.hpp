//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_type_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/postgres/storage/postgres_catalog_set.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/postgres/storage/postgres_type_entry.hpp"

namespace duckdb {
struct CreateTableInfo;
class PostgresResult;
class PostgresSchemaEntry;
struct PGTypeInfo;

class PostgresTypeSet : public PostgresInSchemaSet {
public:
	explicit PostgresTypeSet(PostgresSchemaEntry &schema, std::unique_ptr<PostgresResultSlice> enum_result = nullptr,
	                         std::unique_ptr<PostgresResultSlice> composite_type_result = nullptr);

public:
	optional_ptr<CatalogEntry> CreateType(PostgresTransaction &transaction, CreateTypeInfo &info);

	static std::string GetInitializeEnumsQuery(PostgresVersion version, const std::vector<std::string> &schemas,
	                                      std::string_view type_name = {});
	static std::string GetInitializeCompositesQuery(const std::vector<std::string> &schemas, std::string_view type_name = {});

	optional_ptr<CatalogEntry> ReloadEntry(PostgresTransaction &transaction, const std::string &type_name) override;

protected:
	void LoadEntries(ClientContext &context, PostgresTransaction &transaction) override;
	bool SupportReload() const override {
		return true;
	}

	optional_ptr<CatalogEntry> CreateEnum(PostgresTransaction &transaction, PostgresResult &result, idx_t start_row,
	                                      idx_t end_row);
	optional_ptr<CatalogEntry> CreateCompositeType(PostgresTransaction &transaction, PostgresResult &result,
	                                               idx_t start_row, idx_t end_row);

protected:
	std::unique_ptr<PostgresResultSlice> enum_result;
	std::unique_ptr<PostgresResultSlice> composite_type_result;
};

} // namespace duckdb
