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

#include <absl/base/thread_annotations.h>
#include <absl/container/btree_map.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/manifest_read_state.hpp"
#include "server/remote/iceberg/planning/snapshot_scan_info.hpp"

namespace duckdb {

enum class AvroScanInfoType : uint8_t {
  MANIFEST_LIST,
  MANIFEST_FILE,
};

class IcebergAvroScanInfo : public TableFunctionInfo {
 public:
  IcebergAvroScanInfo(AvroScanInfoType type,
                      const IcebergTableMetadata& metadata,
                      const IcebergSnapshotScanInfo& snapshot_info)
    : type(type), metadata(metadata), snapshot_info(snapshot_info) {}

 public:
  idx_t IcebergVersion() const { return metadata.iceberg_version; }

 public:
  AvroScanInfoType type;
  const IcebergTableMetadata& metadata;
  const IcebergSnapshotScanInfo& snapshot_info;

 public:
  template<typename T>
  bool AllowsDownCast() const {
    return type == T::TYPE;
  }
};

class IcebergManifestListScanInfo : public IcebergAvroScanInfo {
 public:
  static constexpr const AvroScanInfoType TYPE =
    AvroScanInfoType::MANIFEST_LIST;

 public:
  IcebergManifestListScanInfo(const IcebergTableMetadata& metadata,
                              const IcebergSnapshotScanInfo& snapshot_info,
                              std::vector<IcebergManifestListEntry>& result)
    : IcebergAvroScanInfo(TYPE, metadata, snapshot_info), result(result) {}

 public:
  std::vector<IcebergManifestListEntry>& result;
};

class IcebergManifestFileScanInfo : public IcebergAvroScanInfo {
 public:
  static constexpr const AvroScanInfoType TYPE =
    AvroScanInfoType::MANIFEST_FILE;

 public:
  IcebergManifestFileScanInfo(
    const IcebergTableMetadata& metadata,
    const IcebergSnapshotScanInfo& snapshot_info,
    std::vector<IcebergManifestListEntry>& manifest_files,
    const IcebergOptions& options, const std::string& iceberg_path,
    optional_ptr<ManifestEntryReadState> read_state,
    std::vector<idx_t> manifest_indexes);

  idx_t GetManifestIndex(idx_t scan_index) const;
  absl::Mutex& GetManifestLock(idx_t manifest_index);

  void AddEntries(idx_t batch_index, idx_t manifest_index,
                  std::vector<IcebergManifestEntry> entries);
  void FinishBatch(idx_t batch_index);
  void FlushBatches();

 private:
  struct PendingBatch {
    idx_t manifest_index = 0;
    std::vector<IcebergManifestEntry> entries;
    bool finished = false;
  };

  void PublishEntries(idx_t manifest_index,
                      std::vector<IcebergManifestEntry>& entries);

 public:
  std::vector<IcebergManifestListEntry>& manifest_files;
  //! Maps the compact multi-file scan index to the owning manifest-list entry.
  std::vector<idx_t> manifest_indexes;
  //! A manifest Avro file can now be scanned by multiple workers, one per Avro
  //! block. Serialize writes to each owning manifest-list entry while retaining
  //! parallelism between different manifest files.
  std::vector<std::unique_ptr<absl::Mutex>> manifest_locks;
  const IcebergOptions& options;
  std::string iceberg_path;
  //! partition_field_id -> semantic column type (e.g. INTEGER for DAY)
  std::map<idx_t, LogicalType> partition_field_id_to_type;
  optional_ptr<ManifestEntryReadState> read_state;

 private:
  bool in_order = false;
  absl::Mutex batch_lock;
  idx_t next_batch_index ABSL_GUARDED_BY(batch_lock) = 0;
  absl::btree_map<idx_t, PendingBatch> pending_batches
    ABSL_GUARDED_BY(batch_lock);
};

class IcebergAvroMultiFileList : public SimpleMultiFileList {
 public:
  IcebergAvroMultiFileList(std::shared_ptr<IcebergAvroScanInfo> info,
                           std::vector<OpenFileInfo> paths)
    : SimpleMultiFileList(std::move(paths)), info(std::move(info)) {}

 public:
  std::shared_ptr<IcebergAvroScanInfo> info;
};

}  // namespace duckdb
