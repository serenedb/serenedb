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

#include <absl/synchronization/mutex.h>

#include "iresearch/common/file_system.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/planning/iceberg_manifest_read_state.hpp"
#include "iresearch/iceberg/planning/snapshot/iceberg_snapshot_scan_info.hpp"

namespace duckdb {

enum class AvroScanInfoType : uint8_t {
  MANIFEST_LIST,
  MANIFEST_FILE,
};

class IcebergAvroScanInfo : public TableFunctionInfo {
 public:
  IcebergAvroScanInfo(AvroScanInfoType type,
                      const IcebergTableMetadata& metadata,
                      const IcebergSnapshotScanInfo& snapshot_info);
  virtual ~IcebergAvroScanInfo();

 public:
  idx_t IcebergVersion() const { return metadata.iceberg_version; }

 public:
  AvroScanInfoType type;
  const IcebergTableMetadata& metadata;
  const IcebergSnapshotScanInfo& snapshot_info;

 public:
  template<typename TARGET>
  TARGET& Cast() {
    if (type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast AvroScanInfo to type - AvroScanInfo type mismatch");
    }
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    if (type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast AvroScanInfo to type - AvroScanInfo type mismatch");
    }
    return reinterpret_cast<const TARGET&>(*this);
  }
};

class IcebergManifestListScanInfo : public IcebergAvroScanInfo {
 public:
  static constexpr const AvroScanInfoType TYPE =
    AvroScanInfoType::MANIFEST_LIST;

 public:
  IcebergManifestListScanInfo(const IcebergTableMetadata& metadata,
                              const IcebergSnapshotScanInfo& snapshot_info,
                              std::vector<IcebergManifestListEntry>& result);
  virtual ~IcebergManifestListScanInfo();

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
  virtual ~IcebergManifestFileScanInfo();

  idx_t GetManifestIndex(idx_t scan_index) const;
  absl::Mutex& GetManifestLock(idx_t manifest_index);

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
};

class IcebergAvroMultiFileList : public SimpleMultiFileList {
 public:
  IcebergAvroMultiFileList(std::shared_ptr<IcebergAvroScanInfo> info,
                           std::vector<OpenFileInfo> paths);
  virtual ~IcebergAvroMultiFileList();

 public:
  std::shared_ptr<IcebergAvroScanInfo> info;
};

}  // namespace duckdb
