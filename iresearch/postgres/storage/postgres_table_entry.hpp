//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_table_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <span>

#include "iresearch/database_connector/attached.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/postgres/postgres_utils.hpp"

namespace duckdb {

struct PostgresTableInfo {
	PostgresTableInfo() {
		create_info = std::make_unique<CreateTableInfo>();
		create_info->columns.SetAllowDuplicates(true);
	}
	PostgresTableInfo(const std::string &schema, const std::string &table) {
		create_info = std::make_unique<CreateTableInfo>(QualifiedName(Identifier(), Identifier(schema), Identifier(table)));
		create_info->columns.SetAllowDuplicates(true);
	}
	PostgresTableInfo(const SchemaCatalogEntry &schema, const std::string &table) {
		create_info = std::make_unique<CreateTableInfo>((SchemaCatalogEntry &)schema, Identifier(table));
		create_info->columns.SetAllowDuplicates(true);
	}

	const std::string &GetTableName() const {
		return create_info->GetTableName().GetIdentifierName();
	}

	std::unique_ptr<CreateTableInfo> create_info;
	std::vector<PostgresType> postgres_types;
	std::vector<std::string> postgres_names;
	int64_t approx_num_pages = 0;
	bool unique_ctid = false;
	irs::containers::NodeHashMap<int64_t, idx_t> attnum_to_logical;
};

class PostgresTableEntry : public TableCatalogEntry {
public:
	PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info);
	PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, PostgresTableInfo &info);

public:
	const ColumnList &GetColumns() const override;

	std::unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;

	TableFunction GetScanFunction(ClientContext &context, std::unique_ptr<FunctionData> &bind_data) override;

	TableStorageInfo GetStorageInfo(ClientContext &context) override;

	void BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update,
	                           ClientContext &context) override;

	//! Get the copy format (text or binary) that should be used when writing data to this table
	PostgresCopyFormat GetCopyFormat(ClientContext &context);
	std::vector<irs::pg::RemoteType> GetRemoteTypes(std::span<const PhysicalIndex> written) const;
	std::string SelectColumns(std::span<const PhysicalIndex> written) const;
	void CheckColumns(ClientContext &context, const irs::pg::Result &described,
	                  std::span<const PhysicalIndex> written) const;

	static dbconnector::attached::AttachedTable Lookup(ClientContext &ctx, QualifiedName name);

protected:
	ColumnList columns;

public:
	//! Postgres type annotations
	std::vector<PostgresType> postgres_types;
	//! Column names as they are within Postgres
	//! We track these separately because of case sensitivity - Postgres allows e.g. the columns "ID" and "id" together
	//! We would in this case remap them to "ID" and "id:1", while postgres_names store the original names
	std::vector<std::string> postgres_names;
	//! The approximate number of pages a table consumes in Postgres
	std::atomic<int64_t> approx_num_pages;
	bool unique_ctid = true;
};

} // namespace duckdb
