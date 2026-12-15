#pragma once

#include <absl/synchronization/mutex.h>
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/planning/snapshot/iceberg_scan_info.hpp"

namespace duckdb {

class IcebergTableSchemaVersion;
class IcebergManifestStore;
class IcebergScanPlanProvider;
class IcebergScanOrder;
struct IcebergTableFilters;
struct IcebergScanPlanContext;

//! Scan identity and options, configured during binding and frozen before planning or view creation.
//! Consumers only receive a const reference; manifest caches are owned separately by IcebergManifestStore.
struct IcebergScanConfiguration {
	std::shared_ptr<IcebergScanInfo> scan_info;
	std::string path;
	optional_ptr<IcebergTableSchemaVersion> table;
	IcebergOptions options;
	bool server_side_planning_enabled = true;
	bool row_ids_required = false;
};

//! Metadata-planning state shared by filtered views of one Iceberg scan.
//! Delete-file contents and filters created while executing a task are intentionally
//! kept outside this state.
struct IcebergScanPlanState {
	IcebergScanPlanState(ClientContext &context, std::shared_ptr<IcebergScanInfo> scan_info, std::string path,
	                     const IcebergOptions &options);
	~IcebergScanPlanState();

	ClientContext &context;
	FileSystem &fs;

private:
	//! Outlives the manifest caches and readers that reference scan metadata.
	IcebergScanConfiguration configuration;

public:
	const IcebergScanConfiguration &Configuration() const;
	void SetScanInfo(std::shared_ptr<IcebergScanInfo> scan_info) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	void SetOptions(const IcebergOptions &options) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	void SetTable(IcebergTableSchemaVersion &table) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	void DisableServerSidePlanning() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	void RequireRowIds() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	void FreezeConfiguration() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	//! The first planning request selects the provider; subsequent filtered views reuse it.
	IcebergScanPlanProvider &GetScanPlanProvider(const IcebergTableFilters &filters, const IcebergScanOrder &scan_order)
	    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	IcebergManifestStore &GetManifestStore(IcebergScanPlanContext context) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

	mutable absl::Mutex lock;
	//! FIXME: these are only used by deletes, we should find a better way to do this
	mutable irs::containers::NodeHashMap<std::string, IcebergPartition> data_file_partitions ABSL_GUARDED_BY(lock);

private:
	void RequireConfigurable() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	bool configuration_frozen ABSL_GUARDED_BY(lock) = false;
	std::unique_ptr<IcebergManifestStore> manifest_store ABSL_GUARDED_BY(lock);
	//! Destroy the provider before the manifest store it may reference.
	std::unique_ptr<IcebergScanPlanProvider> scan_plan_provider ABSL_GUARDED_BY(lock);
};

} // namespace duckdb
