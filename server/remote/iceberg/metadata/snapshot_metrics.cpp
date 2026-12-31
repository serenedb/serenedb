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

#include <iterator>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>

#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/containers/find.hpp"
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

const IcebergSnapshotMetricItem SNAPSHOT_METRIC_KEYS[] = {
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

std::string_view MetricsTypeToString(IcebergSnapshotMetricType type) {
  for (const auto& item : SNAPSHOT_METRIC_KEYS) {
    if (item.type == type) {
      return item.name;
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Metrics type not implemented: ", static_cast<int>(type)));
}

bool TryParseMetricValue(std::string_view raw_value, int64_t& value) {
  if (raw_value.empty() || !absl::c_all_of(raw_value, absl::ascii_isdigit)) {
    return false;
  }
  return fast_float::from_chars(raw_value.data(),
                                raw_value.data() + raw_value.size(), value)
           .ec == std::errc{};
}

using enum IcebergSnapshotMetricType;

constexpr IcebergSnapshotMetricType kTotals[] = {
  TOTAL_DATA_FILES, TOTAL_DELETE_FILES,     TOTAL_RECORDS,
  TOTAL_FILES_SIZE, TOTAL_POSITION_DELETES, TOTAL_EQUALITY_DELETES,
};

struct FileMetric {
  IcebergSnapshotMetricType added;
  IcebergSnapshotMetricType removed;
  std::optional<IcebergSnapshotMetricType> total;
  int64_t IcebergFileMetrics::* field;
};

constexpr FileMetric kDataFiles{ADDED_DATA_FILES, DELETED_DATA_FILES,
                                TOTAL_DATA_FILES,
                                &IcebergFileMetrics::data_files};
constexpr FileMetric kRecords{ADDED_RECORDS, DELETED_RECORDS, TOTAL_RECORDS,
                              &IcebergFileMetrics::records};
constexpr FileMetric kDeleteFiles{ADDED_DELETE_FILES, REMOVED_DELETE_FILES,
                                  TOTAL_DELETE_FILES,
                                  &IcebergFileMetrics::delete_files};
constexpr FileMetric kPositionDeleteFiles{
  ADDED_POSITION_DELETE_FILES, REMOVED_POSITION_DELETE_FILES, std::nullopt,
  &IcebergFileMetrics::position_delete_files};
constexpr FileMetric kDeletionVectors{ADDED_DVS, REMOVED_DVS, std::nullopt,
                                      &IcebergFileMetrics::deletion_vectors};
constexpr FileMetric kPositionDeletes{
  ADDED_POSITION_DELETES, REMOVED_POSITION_DELETES, TOTAL_POSITION_DELETES,
  &IcebergFileMetrics::position_deletes};
constexpr FileMetric kEqualityDeleteFiles{
  ADDED_EQUALITY_DELETE_FILES, REMOVED_EQUALITY_DELETE_FILES, std::nullopt,
  &IcebergFileMetrics::equality_delete_files};
constexpr FileMetric kEqualityDeletes{
  ADDED_EQUALITY_DELETES, REMOVED_EQUALITY_DELETES, TOTAL_EQUALITY_DELETES,
  &IcebergFileMetrics::equality_deletes};

constexpr FileMetric kDataManifestMetrics[] = {kDataFiles, kRecords};
constexpr FileMetric kDeleteManifestMetrics[] = {
  kDeleteFiles,     kPositionDeleteFiles, kDeletionVectors,
  kPositionDeletes, kEqualityDeleteFiles, kEqualityDeletes,
};

template<typename Add>
void ForEachMetric(const IcebergDataFile& file, Add&& add) {
  switch (file.content) {
    case IcebergManifestEntryContentType::DATA:
      add(kDataFiles, 1);
      add(kRecords, file.record_count);
      break;
    case IcebergManifestEntryContentType::POSITION_DELETES:
      add(kDeleteFiles, 1);
      //! Deletion vectors contribute records, but not position delete files.
      add(file.IsDeletionVector() ? kDeletionVectors : kPositionDeleteFiles, 1);
      add(kPositionDeletes, file.record_count);
      break;
    case IcebergManifestEntryContentType::EQUALITY_DELETES:
      add(kDeleteFiles, 1);
      add(kEqualityDeleteFiles, 1);
      add(kEqualityDeletes, file.record_count);
      break;
  }
}

}  // namespace

void IcebergFileMetrics::Add(const IcebergDataFile& file) {
  files_size = IcebergUtils::AddFileSizeChecked(files_size,
                                                file.GetContentSizeInBytes());
  ForEachMetric(file, [&](const FileMetric& metric, int64_t count) {
    this->*metric.field += count;
  });
}

IcebergSnapshotMetrics::IcebergSnapshotMetrics() {
  //! First snapshot of a table, start all totals at 0
  metrics.reserve(std::size(kTotals));
  for (const auto total : kTotals) {
    metrics.emplace(total, 0);
  }
}

IcebergSnapshotMetrics::IcebergSnapshotMetrics(
  const IcebergSnapshot& parent_snapshot) {
  //! Start metrics from a parent snapshot, inherit all totals
  metrics.reserve(std::size(kTotals));
  for (const auto total : kTotals) {
    if (const auto* inherited =
          irs::FindIn(parent_snapshot.metrics.metrics, total)) {
      metrics.emplace(total, *inherited);
    }
  }
}

IcebergSnapshotMetrics::IcebergSnapshotMetrics(
  const irs::containers::FlatHashMap<std::string, std::string>&
    snapshot_summary) {
  bool file_size_metrics_are_valid = true;
  for (const auto& item : SNAPSHOT_METRIC_KEYS) {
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

void IcebergSnapshotMetrics::AddMetric(IcebergSnapshotMetricType type,
                                       int64_t value) {
  if (value < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Iceberg snapshot metric '",
                            MetricsTypeToString(type), "' cannot be negative"));
  }
  auto& metric = metrics.emplace(type, 0).first->second;
  int64_t updated;
  if (!TryAddOperator::Operation(metric, value, updated)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("Iceberg snapshot metric '", MetricsTypeToString(type),
              "' exceeds the supported BIGINT range"));
  }
  metric = updated;
}

void IcebergSnapshotMetrics::UpdateTotalMetric(IcebergSnapshotMetricType type,
                                               int64_t added, int64_t removed) {
  if (added < 0 || removed < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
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
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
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

void IcebergSnapshotMetrics::AddManifestListEntry(
  const IcebergManifestListEntry& manifest_list_entry) {
  if (!manifest_list_entry.metrics) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("New manifest was produced without metrics!?"));
  }
  const auto& [added, removed] = *manifest_list_entry.metrics;

  if (added.files_size > 0) {
    AddMetric(ADDED_FILES_SIZE, added.files_size);
  }
  if (removed.files_size > 0) {
    AddMetric(REMOVED_FILES_SIZE, removed.files_size);
  }
  UpdateTotalMetric(TOTAL_FILES_SIZE, added.files_size, removed.files_size);

  const bool deletes =
    manifest_list_entry.file.content == IcebergManifestContentType::DELETE;
  for (const auto& metric :
       deletes ? std::span<const FileMetric>{kDeleteManifestMetrics}
               : std::span<const FileMetric>{kDataManifestMetrics}) {
    AddMetric(metric.added, added.*metric.field);
    AddMetric(metric.removed, removed.*metric.field);
    if (metric.total) {
      UpdateTotalMetric(*metric.total, added.*metric.field,
                        removed.*metric.field);
    }
  }
}

void IcebergSnapshotMetrics::RemoveManifestEntry(
  const IcebergManifestEntry& manifest_entry) {
  auto& data_file = manifest_entry.data_file;
  if (!magic_enum::enum_contains(data_file.content)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Unsupported Iceberg manifest entry content type"));
  }
  const auto content_size =
    IcebergUtils::AddFileSizeChecked(0, data_file.GetContentSizeInBytes());
  AddMetric(REMOVED_FILES_SIZE, content_size);
  UpdateTotalMetric(TOTAL_FILES_SIZE, 0, content_size);
  ForEachMetric(data_file, [&](const FileMetric& metric, int64_t count) {
    AddMetric(metric.removed, count);
    if (metric.total) {
      UpdateTotalMetric(*metric.total, 0, count);
    }
  });
}

void IcebergSnapshotMetrics::SetTotalFilesSize(int64_t total_files_size) {
  if (total_files_size < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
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
