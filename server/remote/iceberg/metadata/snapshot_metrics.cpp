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

#include "server/remote/iceberg/metadata/snapshot_metrics.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/snapshot.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/utils.hpp"

namespace duckdb {
namespace {

struct IcebergSnapshotMetricItem {
  IcebergSnapshotMetricType type;
  const char* name;
};

static const IcebergSnapshotMetricItem SNAPSHOT_METRIC_KEYS[] = {
  {IcebergSnapshotMetricType::ADDED_DATA_FILES, "added-data-files"},
  {IcebergSnapshotMetricType::DELETED_DATA_FILES, "deleted-data-files"},
  {IcebergSnapshotMetricType::TOTAL_DATA_FILES, "total-data-files"},
  {IcebergSnapshotMetricType::ADDED_DELETE_FILES, "added-delete-files"},
  {IcebergSnapshotMetricType::ADDED_EQUALITY_DELETE_FILES,
   "added-equality-delete-files"},
  {IcebergSnapshotMetricType::REMOVED_EQUALITY_DELETE_FILES,
   "removed-equality-delete-files"},
  {IcebergSnapshotMetricType::ADDED_POSITION_DELETE_FILES,
   "added-position-delete-files"},
  {IcebergSnapshotMetricType::REMOVED_POSITION_DELETE_FILES,
   "removed-position-delete-files"},
  {IcebergSnapshotMetricType::ADDED_DVS, "added-dvs"},
  {IcebergSnapshotMetricType::REMOVED_DVS, "removed-dvs"},
  {IcebergSnapshotMetricType::REMOVED_DELETE_FILES, "removed-delete-files"},
  {IcebergSnapshotMetricType::TOTAL_DELETE_FILES, "total-delete-files"},
  {IcebergSnapshotMetricType::ADDED_RECORDS, "added-records"},
  {IcebergSnapshotMetricType::DELETED_RECORDS, "deleted-records"},
  {IcebergSnapshotMetricType::TOTAL_RECORDS, "total-records"},
  {IcebergSnapshotMetricType::ADDED_FILES_SIZE, "added-files-size"},
  {IcebergSnapshotMetricType::REMOVED_FILES_SIZE, "removed-files-size"},
  {IcebergSnapshotMetricType::TOTAL_FILES_SIZE, "total-files-size"},
  {IcebergSnapshotMetricType::ADDED_POSITION_DELETES, "added-position-deletes"},
  {IcebergSnapshotMetricType::REMOVED_POSITION_DELETES,
   "removed-position-deletes"},
  {IcebergSnapshotMetricType::TOTAL_POSITION_DELETES, "total-position-deletes"},
  {IcebergSnapshotMetricType::ADDED_EQUALITY_DELETES, "added-equality-deletes"},
  {IcebergSnapshotMetricType::REMOVED_EQUALITY_DELETES,
   "removed-equality-deletes"},
  {IcebergSnapshotMetricType::TOTAL_EQUALITY_DELETES, "total-equality-deletes"},
  {IcebergSnapshotMetricType::DELETED_DUPLICATE_FILES,
   "deleted-duplicate-files"},
  {IcebergSnapshotMetricType::CHANGED_PARTITION_COUNT,
   "changed-partition-count"},
  {IcebergSnapshotMetricType::MANIFESTS_CREATED, "manifests-created"},
  {IcebergSnapshotMetricType::MANIFESTS_KEPT, "manifests-kept"},
  {IcebergSnapshotMetricType::MANIFESTS_REPLACED, "manifests-replaced"},
  {IcebergSnapshotMetricType::ENTRIES_PROCESSED, "entries-processed"},
};

static const idx_t SNAPSHOT_METRIC_KEYS_SIZE =
  sizeof(SNAPSHOT_METRIC_KEYS) / sizeof(IcebergSnapshotMetricItem);

static std::string_view MetricsTypeToString(IcebergSnapshotMetricType type) {
  for (idx_t i = 0; i < SNAPSHOT_METRIC_KEYS_SIZE; i++) {
    auto& item = SNAPSHOT_METRIC_KEYS[i];
    if (item.type == type) {
      return item.name;
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Metrics type not implemented: ", static_cast<int>(type)));
}

static bool TryParseMetricValue(std::string_view raw_value, int64_t& value) {
  if (raw_value.empty() || !absl::c_all_of(raw_value, absl::ascii_isdigit)) {
    return false;
  }
  return fast_float::from_chars(raw_value.data(),
                                raw_value.data() + raw_value.size(), value)
           .ec == std::errc{};
}

}  // namespace

metrics_map_t IcebergSnapshotMetrics::EmptyMetrics() {
  //! First snapshot of a table, start all totals at 0
  return metrics_map_t(
    {{IcebergSnapshotMetricType::TOTAL_DATA_FILES, 0},
     {IcebergSnapshotMetricType::TOTAL_DELETE_FILES, 0},
     {IcebergSnapshotMetricType::TOTAL_RECORDS, 0},
     {IcebergSnapshotMetricType::TOTAL_FILES_SIZE, 0},
     {IcebergSnapshotMetricType::TOTAL_POSITION_DELETES, 0},
     {IcebergSnapshotMetricType::TOTAL_EQUALITY_DELETES, 0}});
}

IcebergSnapshotMetrics::IcebergSnapshotMetrics() : metrics(EmptyMetrics()) {}

void IcebergSnapshotMetrics::InheritMetric(const IcebergSnapshotMetrics& parent,
                                           IcebergSnapshotMetricType metric) {
  auto it = parent.metrics.find(metric);
  if (it == parent.metrics.end()) {
    //! Nothing to inherit
    return;
  }
  metrics[metric] = it->second;
}

IcebergSnapshotMetrics::IcebergSnapshotMetrics(
  const IcebergSnapshot& parent_snapshot) {
  //! Start metrics from a parent snapshot, inherit all totals
  InheritMetric(parent_snapshot.metrics,
                IcebergSnapshotMetricType::TOTAL_DATA_FILES);
  InheritMetric(parent_snapshot.metrics,
                IcebergSnapshotMetricType::TOTAL_DELETE_FILES);
  InheritMetric(parent_snapshot.metrics,
                IcebergSnapshotMetricType::TOTAL_RECORDS);
  InheritMetric(parent_snapshot.metrics,
                IcebergSnapshotMetricType::TOTAL_FILES_SIZE);
  InheritMetric(parent_snapshot.metrics,
                IcebergSnapshotMetricType::TOTAL_POSITION_DELETES);
  InheritMetric(parent_snapshot.metrics,
                IcebergSnapshotMetricType::TOTAL_EQUALITY_DELETES);
}

IcebergSnapshotMetrics::IcebergSnapshotMetrics(
  const irs::containers::FlatHashMap<std::string, std::string>&
    snapshot_summary) {
  bool file_size_metrics_are_valid = true;
  for (idx_t i = 0; i < SNAPSHOT_METRIC_KEYS_SIZE; i++) {
    auto& item = SNAPSHOT_METRIC_KEYS[i];
    const bool is_file_size_metric =
      item.type == IcebergSnapshotMetricType::ADDED_FILES_SIZE ||
      item.type == IcebergSnapshotMetricType::REMOVED_FILES_SIZE ||
      item.type == IcebergSnapshotMetricType::TOTAL_FILES_SIZE;
    auto it = snapshot_summary.find(item.name);
    if (it == snapshot_summary.end()) {
      //! Not present in the summary
      continue;
    }
    int64_t value;
    if (!TryParseMetricValue(it->second, value)) {
      if (is_file_size_metric) {
        file_size_metrics_are_valid = false;
      }
      // Skip invalid metrics
      continue;
    }
    metrics[item.type] = value;
  }
  if (!file_size_metrics_are_valid) {
    metrics.erase(IcebergSnapshotMetricType::ADDED_FILES_SIZE);
    metrics.erase(IcebergSnapshotMetricType::REMOVED_FILES_SIZE);
    metrics.erase(IcebergSnapshotMetricType::TOTAL_FILES_SIZE);
  }
}

void IcebergSnapshotMetrics::AddSizeMetric(IcebergSnapshotMetricType type,
                                           int64_t value) {
  auto& metric = metrics.emplace(type, 0).first->second;
  metric = IcebergUtils::AddFileSizeChecked(metric, value);
}

void IcebergSnapshotMetrics::AddMetric(IcebergSnapshotMetricType type,
                                       int64_t value) {
  if (value < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Iceberg snapshot metric '",
                            MetricsTypeToString(type), "' cannot be negative"));
  }
  auto& metric = metrics.emplace(type, 0).first->second;
  int64_t updated;
  if (!TryAddOperator::Operation(metric, value, updated)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Iceberg snapshot metric '", MetricsTypeToString(type),
              "' exceeds the supported BIGINT range"));
  }
  metric = updated;
}

void IcebergSnapshotMetrics::UpdateTotalMetric(IcebergSnapshotMetricType type,
                                               int64_t added, int64_t removed) {
  if (added < 0 || removed < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot update Iceberg snapshot metric '",
              MetricsTypeToString(type), "' with negative values"));
  }
  auto total_it = metrics.find(type);
  if (total_it == metrics.end()) {
    return;
  }
  int64_t with_added;
  int64_t updated;
  if (!TryAddOperator::Operation(total_it->second, added, with_added) ||
      !TrySubtractOperator::Operation(with_added, removed, updated)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Iceberg snapshot metric '", MetricsTypeToString(type),
              "' exceeds the supported BIGINT range"));
  }
  if (updated < 0) {
    //! An inherited optional total is inconsistent with the files being
    //! removed. Keep it unknown rather than emitting an incorrect value or
    //! rejecting an otherwise valid commit.
    metrics.erase(total_it);
    return;
  }
  total_it->second = updated;
}

void IcebergSnapshotMetrics::UpdateTotalFilesSize(int64_t added,
                                                  int64_t removed) {
  auto total_it = metrics.find(IcebergSnapshotMetricType::TOTAL_FILES_SIZE);
  if (total_it == metrics.end()) {
    return;
  }
  int64_t with_added;
  int64_t updated;
  if (!TryAddOperator::Operation(total_it->second, added, with_added) ||
      !TrySubtractOperator::Operation(with_added, removed, updated)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Iceberg snapshot 'total-files-size' exceeds the "
                            "supported BIGINT range"));
  }
  if (updated < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Iceberg snapshot 'total-files-size' cannot be negative"));
  }
  total_it->second = updated;
}

void IcebergSnapshotMetrics::AddManifestListEntry(
  const IcebergManifestListEntry& manifest_list_entry) {
  if (!manifest_list_entry.metrics) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("New manifest was produced without metrics!?"));
  }
  auto& manifest_metrics = *manifest_list_entry.metrics;

  if (manifest_metrics.added_files_size > 0) {
    AddSizeMetric(IcebergSnapshotMetricType::ADDED_FILES_SIZE,
                  manifest_metrics.added_files_size);
  }
  if (manifest_metrics.removed_files_size > 0) {
    AddSizeMetric(IcebergSnapshotMetricType::REMOVED_FILES_SIZE,
                  manifest_metrics.removed_files_size);
  }
  UpdateTotalFilesSize(manifest_metrics.added_files_size,
                       manifest_metrics.removed_files_size);

  auto& manifest_file = manifest_list_entry.file;
  if (manifest_file.content == IcebergManifestContentType::DELETE) {
    //! Delete file count metrics
    AddMetric(IcebergSnapshotMetricType::ADDED_DELETE_FILES,
              manifest_metrics.added_delete_files);
    AddMetric(IcebergSnapshotMetricType::REMOVED_DELETE_FILES,
              manifest_metrics.removed_delete_files);
    UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_DELETE_FILES,
                      manifest_metrics.added_delete_files,
                      manifest_metrics.removed_delete_files);

    //! Position delete file and record metrics. Deletion vectors contribute
    //! records, but not position delete files.
    AddMetric(IcebergSnapshotMetricType::ADDED_POSITION_DELETE_FILES,
              manifest_metrics.added_position_delete_files);
    AddMetric(IcebergSnapshotMetricType::REMOVED_POSITION_DELETE_FILES,
              manifest_metrics.removed_position_delete_files);
    AddMetric(IcebergSnapshotMetricType::ADDED_DVS,
              manifest_metrics.added_deletion_vectors);
    AddMetric(IcebergSnapshotMetricType::REMOVED_DVS,
              manifest_metrics.removed_deletion_vectors);
    AddMetric(IcebergSnapshotMetricType::ADDED_POSITION_DELETES,
              manifest_metrics.added_position_deletes);
    AddMetric(IcebergSnapshotMetricType::REMOVED_POSITION_DELETES,
              manifest_metrics.removed_position_deletes);
    UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_POSITION_DELETES,
                      manifest_metrics.added_position_deletes,
                      manifest_metrics.removed_position_deletes);

    //! Equality delete file and record metrics
    AddMetric(IcebergSnapshotMetricType::ADDED_EQUALITY_DELETE_FILES,
              manifest_metrics.added_equality_delete_files);
    AddMetric(IcebergSnapshotMetricType::REMOVED_EQUALITY_DELETE_FILES,
              manifest_metrics.removed_equality_delete_files);
    AddMetric(IcebergSnapshotMetricType::ADDED_EQUALITY_DELETES,
              manifest_metrics.added_equality_deletes);
    AddMetric(IcebergSnapshotMetricType::REMOVED_EQUALITY_DELETES,
              manifest_metrics.removed_equality_deletes);
    UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_EQUALITY_DELETES,
                      manifest_metrics.added_equality_deletes,
                      manifest_metrics.removed_equality_deletes);
    return;
  }

  //! Data file count metrics
  AddMetric(IcebergSnapshotMetricType::ADDED_DATA_FILES,
            manifest_metrics.added_data_files);
  AddMetric(IcebergSnapshotMetricType::DELETED_DATA_FILES,
            manifest_metrics.deleted_data_files);
  UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_DATA_FILES,
                    manifest_metrics.added_data_files,
                    manifest_metrics.deleted_data_files);

  //! Data record metrics
  AddMetric(IcebergSnapshotMetricType::ADDED_RECORDS,
            manifest_metrics.added_records);
  AddMetric(IcebergSnapshotMetricType::DELETED_RECORDS,
            manifest_metrics.deleted_records);
  UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_RECORDS,
                    manifest_metrics.added_records,
                    manifest_metrics.deleted_records);
}

void IcebergSnapshotMetrics::RemoveManifestEntry(
  const IcebergManifestEntry& manifest_entry) {
  auto& data_file = manifest_entry.data_file;
  auto content_size = data_file.GetContentSizeInBytes();
  AddSizeMetric(IcebergSnapshotMetricType::REMOVED_FILES_SIZE, content_size);
  UpdateTotalFilesSize(0, content_size);

  switch (data_file.content) {
    case IcebergManifestEntryContentType::DATA:
      AddMetric(IcebergSnapshotMetricType::DELETED_DATA_FILES, 1);
      AddMetric(IcebergSnapshotMetricType::DELETED_RECORDS,
                data_file.record_count);
      UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_DATA_FILES, 0, 1);
      UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_RECORDS, 0,
                        data_file.record_count);
      break;
    case IcebergManifestEntryContentType::POSITION_DELETES:
      AddMetric(IcebergSnapshotMetricType::REMOVED_DELETE_FILES, 1);
      UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_DELETE_FILES, 0, 1);
      if (data_file.IsDeletionVector()) {
        AddMetric(IcebergSnapshotMetricType::REMOVED_DVS, 1);
      } else {
        AddMetric(IcebergSnapshotMetricType::REMOVED_POSITION_DELETE_FILES, 1);
      }
      AddMetric(IcebergSnapshotMetricType::REMOVED_POSITION_DELETES,
                data_file.record_count);
      UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_POSITION_DELETES, 0,
                        data_file.record_count);
      break;
    case IcebergManifestEntryContentType::EQUALITY_DELETES:
      AddMetric(IcebergSnapshotMetricType::REMOVED_DELETE_FILES, 1);
      AddMetric(IcebergSnapshotMetricType::REMOVED_EQUALITY_DELETE_FILES, 1);
      AddMetric(IcebergSnapshotMetricType::REMOVED_EQUALITY_DELETES,
                data_file.record_count);
      UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_DELETE_FILES, 0, 1);
      UpdateTotalMetric(IcebergSnapshotMetricType::TOTAL_EQUALITY_DELETES, 0,
                        data_file.record_count);
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Unsupported Iceberg manifest entry content type"));
  }
}

bool IcebergSnapshotMetrics::HasTotalFilesSize() const {
  return metrics.count(IcebergSnapshotMetricType::TOTAL_FILES_SIZE) != 0;
}

void IcebergSnapshotMetrics::SetTotalFilesSize(int64_t total_files_size) {
  if (total_files_size < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Iceberg snapshot 'total-files-size' cannot be negative"));
  }
  metrics[IcebergSnapshotMetricType::TOTAL_FILES_SIZE] = total_files_size;
}

irs::containers::FlatHashMap<std::string, std::string>
IcebergSnapshotMetrics::ToString() const {
  irs::containers::FlatHashMap<std::string, std::string> result;
  for (auto& entry : metrics) {
    result[MetricsTypeToString(entry.first)] = absl::StrCat(entry.second);
  }
  return result;
}

}  // namespace duckdb
