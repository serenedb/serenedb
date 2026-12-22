
#pragma once

#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_information.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/atomic.hpp"

#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_table_set.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {
class IcebergTransaction;
struct IRCAPISchema;

class IcebergSchemaEntry : public SchemaCatalogEntry {
public:
	IcebergSchemaEntry(Catalog &catalog, CreateSchemaInfo &info);
	~IcebergSchemaEntry() override;

	//! The various levels of namespaces this flattened representation represents
	std::vector<std::string> namespace_items;

public:
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) override;
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction &transaction, ClientContext &context,
	                                       BoundCreateTableInfo &info);
	optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
	                                       TableCatalogEntry &table) override;
	optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo &info) override;
	optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) override;
	optional_ptr<CatalogEntry> CreateTableFunction(CatalogTransaction transaction,
	                                               CreateTableFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction,
	                                              CreateCopyFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreatePragmaFunction(CatalogTransaction transaction,
	                                                CreatePragmaFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) override;
	optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo &info) override;
	void Alter(CatalogTransaction transaction, AlterInfo &info) override;
	void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void DropEntry(ClientContext &context, DropInfo &info) override;
	void DropEntry(ClientContext &context, DropInfo &info, bool delete_entry = false);
	optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;
	bool HandleCreateConflict(CatalogTransaction &transaction, CatalogType catalog_type, const std::string &entry_name,
	                          OnCreateConflict on_conflict);
	bool DoesExist() const {
		return exists.load(std::memory_order_relaxed);
	}
	std::string GetSchemaKey() const {
		return absl::StrCat(this->catalog.GetName().GetIdentifierName(), ".", this->name.GetIdentifierName());
	};
	void LoadProperties(ClientContext &context);

private:
	IcebergTableSet &GetCatalogSet(CatalogType type);
	// does the schema actually exist? default is true, but this is set to false
	// when a verify schema request is made.
	std::atomic<bool> exists;

public:
	IcebergTableSet tables;
	IcebergSchemaInformation schema_info;
};

} // namespace duckdb
