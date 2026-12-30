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

#include <absl/synchronization/mutex.h>

#include "iresearch/types/column_index.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "server/remote/iceberg/planning/scan_info.hpp"

namespace duckdb {

class IcebergManifestStore;
class IcebergScanPlanProvider;
class IcebergScanOrder;
struct IcebergTableFilters;
struct IcebergScanPlanContext;

//! Metadata-planning state shared by filtered views of one Iceberg scan.
//! Delete-file contents and filters created while executing a task are
//! intentionally kept outside this state.
struct IcebergScanPlanState {
  IcebergScanPlanState(ClientContext& context,
                       std::shared_ptr<const IcebergScanInfo> scan_info);
  ~IcebergScanPlanState();

  ClientContext& context;
  FileSystem& fs;
  //! Outlives the manifest caches and readers that reference scan metadata.
  const std::shared_ptr<const IcebergScanInfo> scan_info;

 public:
  //! The server may plan a scan only when it is known which columns are read
  void NoteReadColumns(const std::vector<ColumnIndex>& columns)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  bool ServerMayPlan() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    return columns_known && !sequence_numbers_required;
  }
  bool RowIdsRequired() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    return row_ids_required;
  }
  //! The first planning request selects the provider; subsequent filtered views
  //! reuse it.
  IcebergScanPlanProvider& GetScanPlanProvider(
    const IcebergTableFilters& filters, const IcebergScanOrder& scan_order)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  IcebergManifestStore& GetManifestStore(IcebergScanPlanContext context)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

  mutable absl::Mutex lock;
  //! FIXME: these are only used by deletes, we should find a better way to do
  //! this
  mutable irs::TrackedFlatHashMap<std::string, IcebergPartition>
    data_file_partitions ABSL_GUARDED_BY(lock);

 private:
  bool columns_known ABSL_GUARDED_BY(lock) = false;
  bool row_ids_required ABSL_GUARDED_BY(lock) = false;
  bool sequence_numbers_required ABSL_GUARDED_BY(lock) = false;
  std::unique_ptr<IcebergManifestStore> manifest_store ABSL_GUARDED_BY(lock);
  //! Destroy the provider before the manifest store it may reference.
  std::unique_ptr<IcebergScanPlanProvider> scan_plan_provider
    ABSL_GUARDED_BY(lock);
};

}  // namespace duckdb
