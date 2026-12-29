////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>

#include "iresearch/iceberg/planning/iceberg_manifest_read_state.hpp"
#include "iresearch/iceberg/planning/metadata_io/manifest/bound_iceberg_manifest_entry.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_plan_context.hpp"

namespace duckdb {

struct IcebergManifestScanningState;
struct IcebergDeleteManifestLoadState;

//! Client-side manifest storage and I/O shared by filtered scan views.
//! The caller's planning lock protects publication; delete I/O runs outside it.
//! Owns background data-read tasks and drains them before releasing their
//! storage.
class IcebergManifestStore {
 public:
  IcebergManifestStore(absl::Mutex& lock, IcebergScanPlanContext context);
  ~IcebergManifestStore();

  void LoadManifestList() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void StartDataManifestScan(const std::vector<bool>& matching_manifests,
                             idx_t filter_count)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void ReadDeleteManifests(std::span<const idx_t> manifest_indexes,
                           idx_t filter_count);
  irs::TrackedVector<IcebergDeleteFileReference> GetDeleteFiles(
    std::span<const idx_t> manifest_indexes)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  bool TryGetNextBatch(IcebergDataViewCursor& cursor)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void FinishScanTasks() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void StartPrefetch() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void StopPrefetch() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  const irs::TrackedVector<IcebergManifestListEntry>& DataManifests()
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  const irs::TrackedVector<IcebergManifestListEntry>& DeleteManifests()
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  irs::TrackedVector<std::reference_wrapper<const IcebergManifestListEntry>>
  TransactionDataManifests() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  irs::TrackedVector<std::reference_wrapper<const IcebergManifestListEntry>>
  TransactionDeleteManifests() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

  // Shared with the planner so manifest publication and view binding use the
  // same lock.
  absl::Mutex& lock;

 private:
  idx_t ReadTaskCount() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void ScheduleReadTasks(idx_t count) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

  IcebergScanPlanContext context;
  absl::Mutex delete_manifest_lock ABSL_ACQUIRED_AFTER(lock);
  ManifestEntryReadState read_state;

  bool manifest_list_loaded ABSL_GUARDED_BY(lock) = false;
  bool data_manifest_scan_started ABSL_GUARDED_BY(lock) = false;

  irs::TrackedVector<IcebergManifestListEntry> committed_delete_manifests
    ABSL_GUARDED_BY(lock);
  //! Owns the scan views of pending content; these never refer to Avro files.
  irs::TrackedVector<IcebergManifestListEntry> transaction_delete_manifests
    ABSL_GUARDED_BY(lock);
  irs::TrackedVector<std::shared_ptr<IcebergDeleteManifestLoadState>>
    delete_manifest_loads ABSL_GUARDED_BY(delete_manifest_lock);

  irs::TrackedVector<IcebergManifestListEntry> committed_data_manifests
    ABSL_GUARDED_BY(lock);
  //! Keep track of which manifests we had to eagerly load, so we can emit
  //! batches for them once the data scan is started
  std::vector<bool> eagerly_loaded_data_manifests ABSL_GUARDED_BY(lock);
  irs::TrackedVector<IcebergManifestListEntry> transaction_data_manifests
    ABSL_GUARDED_BY(lock);
  std::unique_ptr<IcebergManifestScanningState> data_manifest_read_state
    ABSL_GUARDED_BY(lock);
  idx_t data_manifest_scan_files ABSL_GUARDED_BY(lock) = 0;
  bool prefetching ABSL_GUARDED_BY(lock) = false;
};

}  // namespace duckdb
