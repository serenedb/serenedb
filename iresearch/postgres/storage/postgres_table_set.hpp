//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_table_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/postgres/storage/postgres_catalog_set.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/postgres/storage/postgres_table_entry.hpp"

namespace duckdb {
struct CreateTableInfo;
class PostgresConnection;
class PostgresResult;
class PostgresSchemaEntry;

class PostgresTableSet : public PostgresInSchemaSet {
public:
	explicit PostgresTableSet(PostgresSchemaEntry &schema, std::unique_ptr<PostgresResultSlice> tables = nullptr);

public:
	optional_ptr<CatalogEntry> CreateTable(PostgresTransaction &transaction, BoundCreateTableInfo &info);

	static std::unique_ptr<PostgresTableInfo> GetTableInfo(PostgresTransaction &transaction, PostgresSchemaEntry &schema,
	                                                  const std::string &table_name);
	static std::unique_ptr<PostgresTableInfo> GetTableInfo(ClientContext &context, PostgresConnection &connection,
	                                                  const std::string &schema_name, const std::string &table_name);
	optional_ptr<CatalogEntry> ReloadEntry(PostgresTransaction &transaction, const std::string &table_name) override;

	void AlterTable(ClientContext &context, PostgresTransaction &transaction, AlterTableInfo &info);

	static std::string GetInitializeQuery(const std::string &schema = {}, std::string_view table = {});
	static std::string GetInitializeQuery(const std::vector<std::string> &schemas, std::string_view table = {});
	static std::string GetInitializeQueryInformationSchema(const std::string &schema = {}, std::string_view table = {});
	static std::string GetInitializeQueryInformationSchema(const std::vector<std::string> &schemas, std::string_view table = {});

protected:
	void LoadEntries(ClientContext &context, PostgresTransaction &transaction) override;
	bool SupportReload() const override {
		return true;
	}
	std::string GetStalenessQuery(ClientContext &context) const override;

	void AlterTable(ClientContext &context, PostgresTransaction &transaction, RenameTableInfo &info);
	void AlterTable(ClientContext &context, PostgresTransaction &transaction, RenameColumnInfo &info);
	void AlterTable(ClientContext &context, PostgresTransaction &transaction, AddColumnInfo &info);
	void AlterTable(ClientContext &context, PostgresTransaction &transaction, RemoveColumnInfo &info);

	static void AddColumn(optional_ptr<PostgresTransaction> transaction, optional_ptr<PostgresSchemaEntry> schema,
	                      const PostgresTypeConfig &type_config, PostgresResult &result, idx_t row,
	                      PostgresTableInfo &table_info);
	static void AddConstraint(PostgresResult &result, idx_t row, PostgresTableInfo &table_info);
	static void AddColumnOrConstraint(optional_ptr<PostgresTransaction> transaction,
	                                  optional_ptr<PostgresSchemaEntry> schema, const PostgresTypeConfig &type_config,
	                                  PostgresResult &result, idx_t row, PostgresTableInfo &table_info);

	void CreateEntries(PostgresTransaction &transaction, PostgresResult &result, idx_t start, idx_t end);

private:
	std::string GetAlterTablePrefix(ClientContext &context, PostgresTransaction &transaction, const std::string &name);
	std::string GetAlterTablePrefix(const std::string &name, optional_ptr<CatalogEntry> entry);
	std::string GetAlterTableColumnName(const std::string &name, optional_ptr<CatalogEntry> entry);

protected:
	std::unique_ptr<PostgresResultSlice> table_result;
};

} // namespace duckdb
