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
	explicit PostgresTableSet(PostgresSchemaEntry &schema, unique_ptr<PostgresResultSlice> tables = nullptr);

public:
	optional_ptr<CatalogEntry> CreateTable(PostgresTransaction &transaction, BoundCreateTableInfo &info);

	static unique_ptr<PostgresTableInfo> GetTableInfo(PostgresTransaction &transaction, PostgresSchemaEntry &schema,
	                                                  const string &table_name);
	static unique_ptr<PostgresTableInfo> GetTableInfo(ClientContext &context, PostgresConnection &connection,
	                                                  const string &schema_name, const string &table_name);
	optional_ptr<CatalogEntry> ReloadEntry(PostgresTransaction &transaction, const string &table_name) override;

	void AlterTable(ClientContext &context, PostgresTransaction &transaction, AlterTableInfo &info);

	static string GetInitializeQuery(const string &schema = string(), const string &table = string());
	static string GetInitializeQuery(const vector<string> &schemas, const string &table = string());
	static string GetInitializeQueryInformationSchema(const string &schema = string(), const string &table = string());
	static string GetInitializeQueryInformationSchema(const vector<string> &schemas, const string &table = string());

protected:
	void LoadEntries(ClientContext &context, PostgresTransaction &transaction) override;
	bool SupportReload() const override {
		return true;
	}
	string GetStalenessQuery(ClientContext &context) const override;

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
	string GetAlterTablePrefix(ClientContext &context, PostgresTransaction &transaction, const string &name);
	string GetAlterTablePrefix(const string &name, optional_ptr<CatalogEntry> entry);
	string GetAlterTableColumnName(const string &name, optional_ptr<CatalogEntry> entry);

protected:
	unique_ptr<PostgresResultSlice> table_result;
};

} // namespace duckdb
