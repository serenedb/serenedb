////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/function/partition_stats.hpp"
#include "server/remote/iceberg/planning/delete_planner.hpp"
#include "server/remote/iceberg/planning/file_pruner.hpp"
#include "server/remote/iceberg/planning/scan_order.hpp"
#include "server/remote/iceberg/planning/scan_plan_provider.hpp"
#include "server/remote/iceberg/planning/scan_plan_state.hpp"
#include "server/remote/iceberg/planning/scan_task.hpp"
#include "server/remote/iceberg/planning/table_filter.hpp"
#include "server/session/result/batched_data_collection.hpp"

namespace duckdb {

//! Plans Iceberg data-file scans independently of DuckDB's MultiFileReader API.
//! A planner represents one filtered view; filtered views share the underlying
//! provider and manifest read state but own their pruning, ordering, and
//! cursors.
class IcebergScanPlanner {
 public:
  IcebergScanPlanner(ClientContext& context,
                     std::shared_ptr<const IcebergScanInfo> scan_info);

  std::unique_ptr<IcebergScanPlanner> CreateView(
    IcebergTableFilters filters) const;

  void SetScanOrder(std::unique_ptr<RowGroupOrderOptions> options);
  void SortFilesByPath();
  void NoteReadColumns(const std::vector<ColumnIndex>& columns) const;

  const IcebergTableFilters& Filters() const { return table_filters; }

  const IcebergTableMetadata& GetMetadata() const {
    return shared_state->scan_info->metadata;
  }
  const IcebergTableSchema& GetSchema() const {
    return shared_state->scan_info->schema;
  }
  ClientContext& GetContext() const { return context; }
  const std::string& GetPath() const {
    return shared_state->scan_info->location;
  }
  const IcebergOptions& GetOptions() const {
    return shared_state->scan_info->options;
  }
  const IcebergSnapshotScanInfo& GetSnapshot() const {
    return shared_state->scan_info->snapshot_info;
  }

  std::optional<IcebergFileScanTask> GetScanTask(idx_t file_id) const;
  //! File enumeration only: does not resolve partition constants or load delete
  //! manifests.
  std::optional<IcebergDataFileDescriptor> GetDataFileDescriptor(
    idx_t file_id) const;
  irs::containers::FlatHashMap<int32_t, Value> GetPartitionConstants(
    idx_t file_id) const;
  void StartPrefetch() const;
  void StopPrefetch() const;
  idx_t GetTotalFileCount() const;
  std::unique_ptr<NodeStatistics> GetCardinality() const;
  void GetStatistics(std::vector<PartitionStatistics>& result) const;
  IcebergPartition GetPartitionForDataFile(std::string_view file_path) const;

 private:
  explicit IcebergScanPlanner(
    std::shared_ptr<IcebergScanPlanState> shared_state_p)
    : shared_state(std::move(shared_state_p)),
      context(shared_state->context),
      fs(shared_state->fs) {}

  IcebergScanPlanProvider& GetScanPlanProvider() const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
  IcebergDeletePlanningContext GetDeletePlanningContext() const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);

  void InitializeView(absl::MutexLock& guard) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
  void EnsureScanOrderApplied(absl::MutexLock& guard) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
  optional_ptr<const BoundIcebergManifestEntry> GetDataFile(
    idx_t file_id, absl::MutexLock& guard) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
  std::string GetOpenPath(std::string recorded_path) const;
  IcebergDataFileDescriptor CreateDataFileDescriptor(
    const BoundIcebergManifestEntry& entry) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
  bool TryGetNextBatch(absl::MutexLock& guard) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
  void FinishScanTasks(absl::MutexLock& guard) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
  void StartDataManifestScan(absl::MutexLock& guard) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);
  std::vector<IcebergDeleteFile> ResolveApplicableDeleteFiles(
    const IcebergDeletePlanningContext& delete_context,
    const BoundIcebergManifestEntry& data_manifest_entry) const;
  bool MatchesDeleteFilters(const IcebergDeletePlanningContext& delete_context,
                            IcebergDeleteFileReference file) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock);

 private:
  std::shared_ptr<IcebergScanPlanState> shared_state;
  ClientContext& context;
  FileSystem& fs;
  IcebergTableFilters table_filters;
  mutable IcebergFilePruner pruner ABSL_GUARDED_BY(shared_state->lock){
    context, GetMetadata(), GetSchema(), table_filters};

  mutable bool view_initialized ABSL_GUARDED_BY(shared_state->lock) = false;
  bool sort_by_path ABSL_GUARDED_BY(shared_state->lock) = false;
  mutable bool sorted_by_path ABSL_GUARDED_BY(shared_state->lock) = false;
  mutable bool has_matching_delete_manifests
    ABSL_GUARDED_BY(shared_state->lock) = false;
  mutable std::vector<BoundIcebergManifestListEntry> delete_manifests
    ABSL_GUARDED_BY(shared_state->lock);
  mutable std::vector<bool> delete_manifest_matches
    ABSL_GUARDED_BY(shared_state->lock);
  mutable std::vector<std::vector<std::optional<bool>>> delete_entry_matches
    ABSL_GUARDED_BY(shared_state->lock);
  mutable IcebergDataViewCursor data_view_cursor
    ABSL_GUARDED_BY(shared_state->lock);
  mutable std::vector<BoundIcebergManifestEntry> data_manifest_entries
    ABSL_GUARDED_BY(shared_state->lock);
  mutable std::vector<BoundIcebergManifestListEntry> data_manifests
    ABSL_GUARDED_BY(shared_state->lock);
  mutable std::vector<bool> data_manifest_matches
    ABSL_GUARDED_BY(shared_state->lock);
  mutable IcebergScanOrder scan_order ABSL_GUARDED_BY(shared_state->lock);
};

}  // namespace duckdb
