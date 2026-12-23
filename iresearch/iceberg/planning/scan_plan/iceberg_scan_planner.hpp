//===----------------------------------------------------------------------===//
//                         DuckDB
//
// planning/scan_plan/iceberg_scan_planner.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types/batched_data_collection.hpp"
#include "iresearch/function/partition_stats.hpp"

#include "iresearch/iceberg/planning/deletes/iceberg_delete_planner.hpp"
#include "iresearch/iceberg/planning/pruning/iceberg_table_filter.hpp"
#include "iresearch/iceberg/planning/scan_order/iceberg_scan_order.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_plan_provider.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_plan_state.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_task.hpp"

namespace duckdb {

class IcebergTableSchemaVersion;
struct IcebergScanPlanContext;

//! Plans Iceberg data-file scans independently of DuckDB's MultiFileReader API.
//! A planner represents one filtered view; filtered views share the underlying
//! provider and manifest read state but own their pruning, ordering, and cursors.
class IcebergScanPlanner {
public:
	IcebergScanPlanner(ClientContext &context, std::shared_ptr<IcebergScanInfo> scan_info, const std::string &path,
	                   const IcebergOptions &options);
	~IcebergScanPlanner();

	std::unique_ptr<IcebergScanPlanner> CreateView(IcebergTableFilters filters) const;

	void SetTable(IcebergTableSchemaVersion &table);
	optional_ptr<IcebergTableSchemaVersion> GetTable() const;
	void SetScanInfo(std::shared_ptr<IcebergScanInfo> scan_info);
	void SetOptions(const IcebergOptions &options);
	void SetScanOrder(std::unique_ptr<RowGroupOrderOptions> options);
	void SortFilesByPath();
	void DisableServerSidePlanning();
	void RequireRowIds();

	const IcebergTableFilters &Filters() const;

	const IcebergTableMetadata &GetMetadata() const;
	const IcebergTableSchema &GetSchema() const;
	ClientContext &GetContext() const;
	const std::string &GetPath() const;
	const IcebergOptions &GetOptions() const;
	bool HasScanInfo() const;
	const IcebergSnapshotScanInfo &GetSnapshot() const;

	std::optional<IcebergFileScanTask> GetScanTask(idx_t file_id) const;
	//! File enumeration only: does not resolve partition constants or load delete manifests.
	std::optional<IcebergDataFileDescriptor> GetDataFileDescriptor(idx_t file_id) const;
	irs::containers::NodeHashMap<int32_t, Value> GetPartitionConstants(idx_t file_id) const;
	void StartPrefetch() const;
	void StopPrefetch() const;
	idx_t GetTotalFileCount() const;
	std::unique_ptr<NodeStatistics> GetCardinality() const;
	void GetStatistics(std::vector<PartitionStatistics> &result) const;
	IcebergPartition GetPartitionForDataFile(const std::string &file_path) const;

private:
	explicit IcebergScanPlanner(std::shared_ptr<IcebergScanPlanState> shared_state);

	IcebergScanPlanProvider &GetScanPlanProvider() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
	IcebergDeletePlanningContext GetDeletePlanningContext() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);

	void InitializeView(absl::MutexLock &guard) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
	void EnsureScanOrderApplied(absl::MutexLock &guard) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
	optional_ptr<const BoundIcebergManifestEntry> GetDataFile(idx_t file_id,
	                                                          absl::MutexLock &guard) const
	    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
	std::string GetOpenPath(std::string recorded_path) const;
	IcebergDataFileDescriptor CreateDataFileDescriptor(const BoundIcebergManifestEntry &entry) const
	    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
	bool TryGetNextBatch(absl::MutexLock &guard) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
	void FinishScanTasks(absl::MutexLock &guard) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
	void StartDataManifestScan(absl::MutexLock &guard) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
	std::vector<IcebergDeleteFile> ResolveApplicableDeleteFiles(const BoundIcebergManifestEntry &data_manifest_entry) const;

private:
	std::shared_ptr<IcebergScanPlanState> shared_state;
	ClientContext &context;
	FileSystem &fs;
	IcebergTableFilters table_filters;

	mutable bool view_initialized ABSL_GUARDED_BY(shared_state->lock) = false;
	mutable std::vector<BoundIcebergManifestListEntry> delete_manifests ABSL_GUARDED_BY(shared_state->lock);
	mutable std::vector<bool> delete_manifest_matches ABSL_GUARDED_BY(shared_state->lock);
	mutable std::atomic<bool> has_matching_delete_manifests {true};
	mutable IcebergDataViewCursor data_view_cursor ABSL_GUARDED_BY(shared_state->lock);
	mutable std::vector<BoundIcebergManifestEntry> data_manifest_entries ABSL_GUARDED_BY(shared_state->lock);
	mutable std::vector<BoundIcebergManifestListEntry> data_manifests ABSL_GUARDED_BY(shared_state->lock);
	mutable std::vector<bool> data_manifest_matches ABSL_GUARDED_BY(shared_state->lock);
	mutable IcebergScanOrder scan_order ABSL_GUARDED_BY(shared_state->lock);
	bool sort_by_path ABSL_GUARDED_BY(shared_state->lock) = false;
	mutable bool sorted_by_path ABSL_GUARDED_BY(shared_state->lock) = false;
};

} // namespace duckdb
