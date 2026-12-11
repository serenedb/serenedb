//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_table_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/database_connector/attached.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/postgres/postgres_utils.hpp"

namespace duckdb {

struct PostgresTableInfo {
	PostgresTableInfo() {
		create_info = make_uniq<CreateTableInfo>();
		create_info->columns.SetAllowDuplicates(true);
	}
	PostgresTableInfo(const string &schema, const string &table) {
		create_info = make_uniq<CreateTableInfo>(QualifiedName(Identifier(), Identifier(schema), Identifier(table)));
		create_info->columns.SetAllowDuplicates(true);
	}
	PostgresTableInfo(const SchemaCatalogEntry &schema, const string &table) {
		create_info = make_uniq<CreateTableInfo>((SchemaCatalogEntry &)schema, Identifier(table));
		create_info->columns.SetAllowDuplicates(true);
	}

	const string &GetTableName() const {
		return create_info->GetTableName().GetIdentifierName();
	}

	unique_ptr<CreateTableInfo> create_info;
	vector<PostgresType> postgres_types;
	vector<string> postgres_names;
	int64_t approx_num_pages = 0;
	unordered_map<int64_t, idx_t> attnum_to_logical;
};

class PostgresTableEntry : public TableCatalogEntry {
public:
	PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info);
	PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, PostgresTableInfo &info);

public:
	const ColumnList &GetColumns() const override;

	unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;

	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override;

	TableStorageInfo GetStorageInfo(ClientContext &context) override;

	void BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update,
	                           ClientContext &context) override;

	//! Get the copy format (text or binary) that should be used when writing data to this table
	PostgresCopyFormat GetCopyFormat(ClientContext &context);
	std::vector<irs::pg::RemoteType> GetRemoteTypes() const;

	static dbconnector::attached::AttachedTable Lookup(ClientContext &ctx, QualifiedName name);

protected:
	ColumnList columns;

public:
	//! Postgres type annotations
	vector<PostgresType> postgres_types;
	//! Column names as they are within Postgres
	//! We track these separately because of case sensitivity - Postgres allows e.g. the columns "ID" and "id" together
	//! We would in this case remap them to "ID" and "id:1", while postgres_names store the original names
	vector<string> postgres_names;
	//! The approximate number of pages a table consumes in Postgres
	std::atomic<int64_t> approx_num_pages;
};

} // namespace duckdb
