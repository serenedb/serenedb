
#pragma once

#include <memory>
#include <string>
#include <absl/synchronization/mutex.h>
#include <absl/base/thread_annotations.h>
#include <vector>

#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"

namespace duckdb {
struct CreateSchemaInfo;

class IcebergSchemaSet {
public:
	explicit IcebergSchemaSet(Catalog &catalog);

public:
	void LoadEntries(ClientContext &context);
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const std::string &name, OnEntryNotFound if_not_found);
	void Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback);
	std::vector<std::shared_ptr<IcebergSchemaEntry>> GetEntries(ClientContext &context);
	void AddEntry(const std::string &name, std::shared_ptr<IcebergSchemaEntry> entry);
	void RemoveEntry(const std::string &name);

protected:
	void LoadEntriesInternal(ClientContext &context) ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);
	std::shared_ptr<IcebergSchemaEntry> CreateEntryInternal(std::shared_ptr<IcebergSchemaEntry> entry)
	    ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);

public:
	Catalog &catalog;

private:
	void ApplyListResult(IcebergListSchemasResult schemas) ABSL_EXCLUSIVE_LOCKS_REQUIRED(entry_lock);
	absl::Mutex entry_lock;
	irs::containers::NodeHashMap<std::string, std::shared_ptr<IcebergSchemaEntry>> entries ABSL_GUARDED_BY(entry_lock);
};

} // namespace duckdb
