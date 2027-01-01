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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class IcebergSnapshot;
struct IcebergManifestEntry;
struct IcebergManifestListEntry;

//! Taken from https://iceberg.apache.org/spec/#metrics
enum class IcebergSnapshotMetricType : uint8_t {
  //! added-data-files - Number of data files added in the snapshot
  ADDED_DATA_FILES,
  //! deleted-data-files - Number of data files deleted in the snapshot
  DELETED_DATA_FILES,
  //! total-data-files - Total number of live data files in the snapshot
  TOTAL_DATA_FILES,
  //! added-delete-files - Number of positional/equality delete files and
  //! deletion vectors added in the snapshot
  ADDED_DELETE_FILES,
  //! added-equality-delete-files - Number of equality delete files added in the
  //! snapshot
  ADDED_EQUALITY_DELETE_FILES,
  //! removed-equality-delete-files - Number of equality delete files removed in
  //! the snapshot
  REMOVED_EQUALITY_DELETE_FILES,
  //! added-position-delete-files - Number of position delete files added in the
  //! snapshot
  ADDED_POSITION_DELETE_FILES,
  //! removed-position-delete-files - Number of position delete files removed in
  //! the snapshot
  REMOVED_POSITION_DELETE_FILES,
  //! added-dvs - Number of deletion vectors added in the snapshot
  ADDED_DVS,
  //! removed-dvs - Number of deletion vectors removed in the snapshot
  REMOVED_DVS,
  //! removed-delete-files - Number of positional/equality delete files and
  //! deletion vectors removed in the snapshot
  REMOVED_DELETE_FILES,
  //! total-delete-files - Total number of live positional/equality delete files
  //! and deletion vectors in the snapshot
  TOTAL_DELETE_FILES,
  //! added-records - Number of records added in the snapshot
  ADDED_RECORDS,
  //! deleted-records - Number of records deleted in the snapshot
  DELETED_RECORDS,
  //! total-records - Total number of records in the snapshot
  TOTAL_RECORDS,
  //! added-files-size - The size of files added in the snapshot
  ADDED_FILES_SIZE,
  //! removed-files-size - The size of files removed in the snapshot
  REMOVED_FILES_SIZE,
  //! total-files-size - Total size of live files in the snapshot
  TOTAL_FILES_SIZE,
  //! added-position-deletes - Number of position delete records added in the
  //! snapshot
  ADDED_POSITION_DELETES,
  //! removed-position-deletes - Number of position delete records removed in
  //! the snapshot
  REMOVED_POSITION_DELETES,
  //! total-position-deletes - Total number of position delete records in the
  //! snapshot
  TOTAL_POSITION_DELETES,
  //! added-equality-deletes - Number of equality delete records added in the
  //! snapshot
  ADDED_EQUALITY_DELETES,
  //! removed-equality-deletes - Number of equality delete records removed in
  //! the snapshot
  REMOVED_EQUALITY_DELETES,
  //! total-equality-deletes - Total number of equality delete records in the
  //! snapshot
  TOTAL_EQUALITY_DELETES,
  //! deleted-duplicate-files - Number of duplicate files deleted (duplicates
  //! are files recorded more than once in the
  //! manifest)
  DELETED_DUPLICATE_FILES,
  //! changed-partition-count - Number of partitions with files added or removed
  //! in the snapshot
  CHANGED_PARTITION_COUNT,
  //! manifests-created - Number of manifest files created in the snapshot
  MANIFESTS_CREATED,
  //! manifests-kept - Number of manifest files kept in the snapshot
  MANIFESTS_KEPT,
  //! manifests-replaced - Number of manifest files replaced in the snapshot
  MANIFESTS_REPLACED,
  //! entries-processed - Number of manifest entries processed in the snapshot
  ENTRIES_PROCESSED,
};

using metrics_map_t =
  irs::containers::FlatHashMap<IcebergSnapshotMetricType, int64_t>;

struct IcebergSnapshotMetrics {
 public:
  IcebergSnapshotMetrics();
  IcebergSnapshotMetrics(const IcebergSnapshot& parent_snapshot);
  IcebergSnapshotMetrics(
    const irs::containers::FlatHashMap<std::string, std::string>& summary);

 public:
  void AddManifestListEntry(
    const IcebergManifestListEntry& manifest_list_entry);
  void RemoveManifestEntry(const IcebergManifestEntry& manifest_entry);
  bool HasTotalFilesSize() const {
    return metrics.count(IcebergSnapshotMetricType::TOTAL_FILES_SIZE) != 0;
  }
  void SetTotalFilesSize(int64_t total_files_size);
  irs::containers::FlatHashMap<std::string, std::string> ToString() const;

 private:
  void AddSizeMetric(IcebergSnapshotMetricType type, int64_t value);
  void AddMetric(IcebergSnapshotMetricType type, int64_t value);
  void UpdateTotalMetric(IcebergSnapshotMetricType type, int64_t added,
                         int64_t removed);
  void UpdateTotalFilesSize(int64_t added, int64_t removed);
  void InheritMetric(const IcebergSnapshotMetrics& parent,
                     IcebergSnapshotMetricType metric);
  static metrics_map_t EmptyMetrics();

 private:
  metrics_map_t metrics;
};

}  // namespace duckdb
