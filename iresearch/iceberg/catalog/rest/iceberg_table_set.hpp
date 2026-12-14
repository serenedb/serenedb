
#pragma once

#include "iresearch/catalog/catalog_entry.hpp"
#include <absl/synchronization/mutex.h>
#include <absl/base/thread_annotations.h>
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_data.hpp"

namespace duckdb {
struct CreateTableInfo;
struct DropInfo;
class IcebergSchemaEntry;
class IcebergTransaction;
class LoadTableCachePublication;

class IcebergTableSet {
public:
	explicit IcebergTableSet(IcebergSchemaEntry &schema);

public:
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const EntryLookupInfo &lookup);
	void Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback);
	void ScanTables(ClientContext &context, const std::function<void(IcebergTable &)> &callback);
	void DropEntry(ClientContext &context, DropInfo &info, bool delete_entry);
	void RenameEntry(const std::string &name, const std::string &new_name, IcebergTable &&new_table);
	static IcebergTable &CreateNewEntry(ClientContext &context, IcebergCatalog &catalog, IcebergSchemaEntry &schema,
	                                    CreateTableInfo &info);

private:
	bool TryFillEntryFromCache(ClientContext &context, IcebergTable &table);
	void ScanEagerEntries(ClientContext &context, const std::function<void(CatalogEntry &)> &callback)
	    ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);
	bool ApplyLoadResult(ClientContext &context, IcebergTable &table, IcebergLoadTableResult result,
	                     LoadTableCachePublication &publication);
	CatalogEntry &GetScanEntry(IcebergTable &table_info) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);
	IcebergTableSchemaVersion &GetOrCreateDummy(IcebergTable &table_info) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);
	void LoadEntriesInternal(ClientContext &context) ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);
	void ApplyListResult(IcebergListTablesResult tables) ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);
	std::shared_ptr<IcebergTable> CreateEntryInternal(const std::string &name, IcebergTable &&table,
	                                             std::shared_ptr<IcebergTable> &old_entry) ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);

public:
	//! return true if request to LoadTableInformation was successful and entry has been filled
	//! or if entry is already filled. Returns False otherwise
	bool FillEntry(ClientContext &context, IcebergTable &table);

	//! View operations
	optional_ptr<CatalogEntry> GetViewEntry(ClientContext &context, const std::string &view_name);
	void ScanViews(ClientContext &context, const std::function<void(CatalogEntry &)> &callback);

public:
	IcebergSchemaEntry &schema;
	Catalog &catalog;

private:
	const irs::containers::NodeHashSet<std::string> &LoadViewEntries(ClientContext &context);
	//! True when transaction-local state decides the lookup, including a deleted view with a null entry.
	bool TryGetLocalViewEntry(ClientContext &context, const std::string &view_name, optional_ptr<CatalogEntry> &entry);
	const irs::containers::NodeHashSet<std::string> &ApplyViewListResult(ClientContext &context, IcebergListViewsResult views);
	optional_ptr<CatalogEntry> ApplyViewLoadResult(ClientContext &context, const std::string &view_name,
	                                               IcebergLoadViewResult result);

	absl::Mutex entry_lock;
	irs::containers::NodeHashMap<std::string, std::shared_ptr<IcebergTable>> entries ABSL_GUARDED_BY(entry_lock);
};

} // namespace duckdb
