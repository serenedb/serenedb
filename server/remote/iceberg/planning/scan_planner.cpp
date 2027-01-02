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

#include "server/remote/iceberg/planning/scan_planner.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/remote/iceberg/metadata/partition_constants.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/planning/file_pruner.hpp"
#include "server/remote/iceberg/planning/scan_plan_provider.hpp"
#include "server/remote/iceberg/planning/scan_statistics.hpp"
#include "server/remote/iceberg/utils.hpp"

namespace duckdb {

IcebergScanPlanner::IcebergScanPlanner(
  ClientContext& context_p, std::shared_ptr<const IcebergScanInfo> scan_info)
  : shared_state(
      std::make_shared<IcebergScanPlanState>(context_p, std::move(scan_info))),
    context(shared_state->context),
    fs(shared_state->fs) {}

std::unique_ptr<IcebergScanPlanner> IcebergScanPlanner::CreateView(
  IcebergTableFilters filters) const {
  std::unique_ptr<RowGroupOrderOptions> filtered_scan_order;
  bool filtered_sort_by_path;
  {
    absl::MutexLock guard(shared_state->lock);
    filtered_scan_order = scan_order.CopyOptions();
    filtered_sort_by_path = sort_by_path;
  }
  auto result =
    std::unique_ptr<IcebergScanPlanner>(new IcebergScanPlanner(shared_state));
  result->table_filters = std::move(filters);
  if (filtered_scan_order) {
    result->SetScanOrder(std::move(filtered_scan_order));
  }
  if (filtered_sort_by_path) {
    result->SortFilesByPath();
  }
  return result;
}

void IcebergScanPlanner::SetScanOrder(
  std::unique_ptr<RowGroupOrderOptions> order_options) {
  absl::MutexLock guard(shared_state->lock);
  scan_order.Set(std::move(order_options));
}

void IcebergScanPlanner::SortFilesByPath() {
  absl::MutexLock guard(shared_state->lock);
  sort_by_path = true;
}

void IcebergScanPlanner::NoteReadColumns(
  const std::vector<ColumnIndex>& columns) const {
  absl::MutexLock guard(shared_state->lock);
  shared_state->NoteReadColumns(columns);
}

IcebergScanPlanProvider& IcebergScanPlanner::GetScanPlanProvider() const {
  return shared_state->GetScanPlanProvider(table_filters, scan_order);
}

IcebergDeletePlanningContext IcebergScanPlanner::GetDeletePlanningContext()
  const {
  return {context,
          fs,
          GetPath(),
          GetOptions(),
          GetMetadata(),
          GetSchema(),
          table_filters,
          data_manifests,
          delete_manifests,
          delete_manifest_matches,
          GetScanPlanProvider()};
}

void IcebergScanPlanner::InitializeView(absl::MutexLock& guard) const {
  if (view_initialized) {
    return;
  }
  GetScanPlanProvider().LoadManifestList();
  auto& committed_data = GetScanPlanProvider().DataManifests();
  irs::containers::ReserveMore(data_manifest_matches, committed_data.size());
  irs::containers::ReserveMore(data_manifests, committed_data.size());
  for (auto& manifest : committed_data) {
    data_manifests.emplace_back(data_manifests.size(), manifest);
    data_manifest_matches.push_back(
      pruner.ManifestMatchesFilter(manifest.file));
  }
  for (auto& manifest : GetScanPlanProvider().TransactionDataManifests()) {
    data_manifests.emplace_back(data_manifests.size(), manifest);
    data_manifest_matches.push_back(
      pruner.ManifestMatchesFilter(manifest.get().file));
  }
  auto& committed_deletes = GetScanPlanProvider().DeleteManifests();
  bool has_matching_deletes = false;
  irs::containers::ReserveMore(delete_manifest_matches,
                               committed_deletes.size());
  irs::containers::ReserveMore(delete_manifests, committed_deletes.size());
  for (auto& manifest : committed_deletes) {
    delete_manifests.emplace_back(delete_manifests.size(), manifest);
    auto matches = pruner.ManifestMatchesFilter(manifest.file);
    delete_manifest_matches.push_back(matches);
    has_matching_deletes |= matches;
  }
  for (auto& manifest : GetScanPlanProvider().TransactionDeleteManifests()) {
    delete_manifests.emplace_back(delete_manifests.size(), manifest);
    auto matches = pruner.ManifestMatchesFilter(manifest.get().file);
    delete_manifest_matches.push_back(matches);
    has_matching_deletes |= matches;
  }
  delete_entry_matches.resize(delete_manifests.size());
  has_matching_delete_manifests = has_matching_deletes;
  view_initialized = true;
}

void IcebergScanPlanner::StartDataManifestScan(absl::MutexLock&) const {
  D_ASSERT(view_initialized);
  GetScanPlanProvider().StartDataManifestScan(data_manifest_matches,
                                              table_filters.FilterCount());
}

bool IcebergScanPlanner::TryGetNextBatch(absl::MutexLock&) const {
  return GetScanPlanProvider().TryGetNextBatch(data_view_cursor);
}

void IcebergScanPlanner::FinishScanTasks(absl::MutexLock&) const {
  GetScanPlanProvider().FinishScanTasks();
}

optional_ptr<const BoundIcebergManifestEntry> IcebergScanPlanner::GetDataFile(
  idx_t file_id, absl::MutexLock& guard) const {
  InitializeView(guard);
  StartDataManifestScan(guard);
  if (file_id < data_manifest_entries.size()) {
    return data_manifest_entries[file_id];
  }
  auto& only_files = shared_state->scan_info->only_files;
  auto pending = shared_state->scan_info->pending;
  if (pending && !pending->ReplacesData()) {
    pending = nullptr;
  }
  while (file_id >= data_manifest_entries.size()) {
    if (!TryGetNextBatch(guard)) {
      FinishScanTasks(guard);
      return nullptr;
    }
    auto& batch = data_view_cursor.current_batch;
    auto& bound_manifest = data_manifests[batch.manifest_list_entry_idx];
    auto& manifest_file = bound_manifest.entry.file;
    if (!data_manifest_matches[batch.manifest_list_entry_idx]) {
      data_view_cursor.current_batch_offset = batch.end_index;
    }
    for (; data_view_cursor.current_batch_offset < batch.end_index &&
           file_id >= data_manifest_entries.size();
         data_view_cursor.current_batch_offset++) {
      auto& manifest_entry =
        batch.entries[data_view_cursor.current_batch_offset];
      auto& data_file = manifest_entry.data_file;
      auto bound_entry = bound_manifest.BindEntry(manifest_entry);
      if (manifest_entry.status == IcebergManifestEntryStatusType::DELETED) {
        continue;
      }
      if ((!only_files.empty() && !only_files.contains(data_file.file_path)) ||
          (pending && pending->Replaces({data_file.file_path}))) {
        continue;
      }
      if (table_filters.HasFilters() &&
          !pruner.FileMatchesFilter(manifest_file, manifest_entry)) {
        continue;
      }
      if (absl::EqualsIgnoreCase(data_file.file_format, "puffin")) {
        continue;
      }
      data_manifest_entries.push_back(bound_entry);
    }
    if (data_view_cursor.current_batch_offset >= batch.end_index) {
      data_view_cursor.has_current_batch = false;
    }
  }
  return data_manifest_entries[file_id];
}

void IcebergScanPlanner::EnsureScanOrderApplied(absl::MutexLock& guard) const {
  const bool order_pending = scan_order.IsPending();
  const bool sort_pending = sort_by_path && !sorted_by_path;
  if (!order_pending && !sort_pending) {
    return;
  }
  idx_t materialized = 0;
  while (GetDataFile(materialized, guard)) {
    materialized++;
  }
  if (order_pending) {
    scan_order.Apply(context, GetSchema(), has_matching_delete_manifests,
                     data_manifest_entries);
  }
  if (sort_pending) {
    auto order = irs::Indexes<idx_t>(data_manifest_entries.size());
    auto& entries = data_manifest_entries;
    absl::c_sort(
      order, [&entries](idx_t lhs, idx_t rhs) ABSL_NO_THREAD_SAFETY_ANALYSIS {
        return entries[lhs].entry.data_file.file_path <
               entries[rhs].entry.data_file.file_path;
      });
    std::vector<BoundIcebergManifestEntry> sorted;
    sorted.reserve(order.size());
    for (auto idx : order) {
      sorted.push_back(data_manifest_entries[idx]);
    }
    data_manifest_entries = std::move(sorted);
    sorted_by_path = true;
  }
}

std::string IcebergScanPlanner::GetOpenPath(std::string recorded_path) const {
  if (!GetOptions().allow_moved_paths) {
    return recorded_path;
  }
  return IcebergUtils::GetFullPath(GetPath(), GetMetadata().location,
                                   recorded_path);
}

IcebergDataFileDescriptor IcebergScanPlanner::CreateDataFileDescriptor(
  const BoundIcebergManifestEntry& entry) const {
  auto& file = entry.entry.data_file;
  auto& manifest = data_manifests[entry.manifest_file_idx].entry.file;
  IcebergDataFileDescriptor task;
  task.original_file_path = file.file_path;
  task.file_path = GetOpenPath(file.file_path);
  task.file_format = file.file_format;
  task.file_size_in_bytes = file.file_size_in_bytes;
  task.record_count = file.record_count;
  task.sequence_number = entry.entry.GetSequenceNumber(manifest);
  task.first_row_id = entry.HasFirstRowId()
                        ? std::optional<int64_t>(entry.GetFirstRowId())
                        : std::nullopt;
  task.partition_spec_id = manifest.partition_spec_id;
  return task;
}

std::optional<IcebergDataFileDescriptor>
IcebergScanPlanner::GetDataFileDescriptor(idx_t file_id) const {
  absl::MutexLock guard(shared_state->lock);
  GetDataFile(file_id, guard);
  EnsureScanOrderApplied(guard);
  if (file_id >= data_manifest_entries.size()) {
    return std::nullopt;
  }
  return CreateDataFileDescriptor(data_manifest_entries[file_id]);
}

irs::containers::FlatHashMap<int32_t, Value>
IcebergScanPlanner::GetPartitionConstants(idx_t file_id) const {
  absl::MutexLock guard(shared_state->lock);
  GetDataFile(file_id, guard);
  EnsureScanOrderApplied(guard);
  const auto& entry = data_manifest_entries.at(file_id);
  return IcebergPartitionConstants::Resolve(
    data_manifests[entry.manifest_file_idx].entry.file.partition_spec_id,
    entry.entry.data_file.partition_info, GetMetadata(), GetSchema());
}

std::optional<IcebergFileScanTask> IcebergScanPlanner::GetScanTask(
  idx_t file_id) const {
  std::optional<BoundIcebergManifestEntry> entry;
  std::optional<IcebergDeletePlanningContext> deletes;
  IcebergFileScanTask task;
  {
    absl::MutexLock guard(shared_state->lock);
    GetDataFile(file_id, guard);
    EnsureScanOrderApplied(guard);
    if (file_id >= data_manifest_entries.size()) {
      return std::nullopt;
    }
    entry.emplace(data_manifest_entries[file_id]);
    task = IcebergFileScanTask(CreateDataFileDescriptor(*entry));
    task.partition_constants = IcebergPartitionConstants::Resolve(
      task.partition_spec_id, entry->entry.data_file.partition_info,
      GetMetadata(), GetSchema());
    if (!has_matching_delete_manifests) {
      return task;
    }
    deletes.emplace(GetDeletePlanningContext());
  }
  task.delete_files = ResolveApplicableDeleteFiles(*deletes, *entry);
  return task;
}

void IcebergScanPlanner::StartPrefetch() const {
  absl::MutexLock guard(shared_state->lock);
  InitializeView(guard);
  StartDataManifestScan(guard);
  GetScanPlanProvider().StartPrefetch();
}

void IcebergScanPlanner::StopPrefetch() const {
  absl::MutexLock guard(shared_state->lock);
  GetScanPlanProvider().StopPrefetch();
}

idx_t IcebergScanPlanner::GetTotalFileCount() const {
  idx_t file_id = 0;
  while (GetDataFileDescriptor(file_id)) {
    file_id++;
  }
  return file_id;
}

std::unique_ptr<NodeStatistics> IcebergScanPlanner::GetCardinality() const {
  if (GetMetadata().iceberg_version == 1) {
    return nullptr;
  }
  absl::MutexLock guard(shared_state->lock);
  InitializeView(guard);
  const IcebergScanStatistics statistics(data_manifests, data_manifest_matches,
                                         delete_manifests,
                                         delete_manifest_matches);
  const auto estimate = statistics.EstimateCardinality();
  if (!estimate) {
    return nullptr;
  }
  return std::make_unique<NodeStatistics>(*estimate,
                                          *statistics.CountDataRows());
}

void IcebergScanPlanner::GetStatistics(
  std::vector<PartitionStatistics>& result) const {
  auto& scan_info = *shared_state->scan_info;
  if (GetMetadata().iceberg_version == 1 || !scan_info.only_files.empty() ||
      (scan_info.pending && scan_info.pending->ReplacesData())) {
    return;
  }
  absl::MutexLock guard(shared_state->lock);
  InitializeView(guard);
  auto count = IcebergScanStatistics(data_manifests, data_manifest_matches,
                                     delete_manifests, delete_manifest_matches)
                 .ExactRowCount();
  if (!count) {
    return;
  }
  PartitionStatistics stats;
  stats.count = *count;
  stats.count_type = CountType::COUNT_EXACT;
  result.push_back(stats);
}

IcebergPartition IcebergScanPlanner::GetPartitionForDataFile(
  std::string_view file_path) const {
  SDB_ASSERT(!GetOptions().allow_moved_paths);
  absl::MutexLock guard(shared_state->lock);
  auto& partitions = shared_state->data_file_partitions;
  if (partitions.empty()) {
    InitializeView(guard);
    FinishScanTasks(guard);
    for (const auto& manifest : data_manifests) {
      for (const auto& entry : manifest.entry.GetManifestEntries()) {
        if (entry.status != IcebergManifestEntryStatusType::DELETED) {
          partitions.try_emplace(entry.data_file.file_path,
                                 manifest.entry.file.partition_spec_id,
                                 entry.data_file.partition_info);
        }
      }
    }
  }
  const auto entry = partitions.find(file_path);
  SDB_ENSURE(entry != partitions.end(), "Could not find data file '", file_path,
             "' in manifest entries");
  return entry->second;
}

bool IcebergScanPlanner::MatchesDeleteFilters(
  const IcebergDeletePlanningContext& delete_context,
  IcebergDeleteFileReference delete_file) const {
  const auto manifests = delete_context.delete_manifests;
  if (delete_file.manifest_idx >= manifests.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Delete manifest index ", delete_file.manifest_idx,
              " is out of bounds for ", manifests.size(), " manifests"));
  }
  const auto& entries =
    manifests[delete_file.manifest_idx].entry.GetManifestEntries();
  if (delete_file.entry_idx >= entries.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Delete manifest entry index ", delete_file.entry_idx,
              " is out of bounds for manifest ", delete_file.manifest_idx));
  }
  if (!table_filters.HasFilters()) {
    return true;
  }
  auto& entry_matches = delete_entry_matches[delete_file.manifest_idx];
  if (entry_matches.size() < entries.size()) {
    entry_matches.resize(entries.size());
  }
  auto& matches = entry_matches[delete_file.entry_idx];
  if (!matches) {
    matches = IcebergDeletePlanner::DeleteEntryMatchesFilters(
      delete_context, pruner, delete_file.manifest_idx,
      entries[delete_file.entry_idx]);
  }
  return *matches;
}

std::vector<IcebergDeleteFile> IcebergScanPlanner::ResolveApplicableDeleteFiles(
  const IcebergDeletePlanningContext& delete_context,
  const BoundIcebergManifestEntry& data_manifest_entry) const {
  const auto indexes = IcebergDeletePlanner::GetDeleteManifestsForDataFile(
    delete_context, data_manifest_entry);
  if (indexes.empty()) {
    return {};
  }
  auto& provider = delete_context.provider;
  provider.ReadDeleteManifests(indexes, table_filters.FilterCount());
  std::vector<IcebergDeleteFileReference> files;
  {
    absl::MutexLock guard(shared_state->lock);
    files = provider.GetDeleteFiles(indexes);
    std::erase_if(
      files, [&](auto file) ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state->lock) {
        return !MatchesDeleteFilters(delete_context, file);
      });
  }
  std::vector<IcebergDeleteFile> result;
  IcebergFilePruner matcher(context, GetMetadata(), GetSchema(), table_filters);
  for (const auto& delete_file : files) {
    const auto& delete_manifest =
      delete_context.delete_manifests[delete_file.manifest_idx].entry;
    const auto& delete_entry =
      delete_manifest.GetManifestEntries()[delete_file.entry_idx];
    if (IcebergDeletePlanner::DeleteEntryAppliesToDataFile(
          delete_context, matcher, delete_file.manifest_idx, delete_entry,
          data_manifest_entry)) {
      auto& applicable = result.emplace_back(delete_entry.data_file);
      applicable.file_path = GetOpenPath(std::move(applicable.file_path));
      applicable.sequence_number =
        delete_entry.GetSequenceNumber(delete_manifest.file);
    }
  }
  return result;
}

}  // namespace duckdb
