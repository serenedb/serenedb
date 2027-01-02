////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/storage/file_manifest.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/io/cache/external_file_cache_util.hpp"
#include "iresearch/io/cache/validation_mode.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "server/catalog/transaction.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/remote/iceberg/deletes/data.hpp"
#include "server/remote/iceberg/metadata/snapshot.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/planning/multi_file_list.hpp"
#include "server/remote/iceberg/planning/snapshot_scan_info.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::search {

void FileManifest::Write(duckdb::BinarySerializer& out) const {
  SDB_IF_FAILURE("manifest_version_only") {
    irs::utils::WriteTuple(out, FileManifest{.version = version});
    return;
  }
  irs::utils::WriteTuple(out, *this);
}

const duckdb::MultiFileColumnDefinition* IcebergTableColumns::Find(
  std::string_view name) const {
  return irs::FindIf(columns,
                     [&](const auto& column) { return column.name == name; });
}

std::shared_ptr<const FileManifest> FileManifest::Read(
  duckdb::BinaryDeserializer& in) {
  auto manifest = std::make_shared<FileManifest>();
  irs::utils::ReadTuple(in, *manifest);
  return manifest;
}

}  // namespace sdb::search
namespace sdb::connector {
namespace {

const std::vector<duckdb::MultiFileColumnDefinition>& GlobalScanColumns(
  const duckdb::MultiFileBindData& bind) {
  return bind.reader_bind.schema.empty() ? bind.columns
                                         : bind.reader_bind.schema;
}

void FillDataFile(const duckdb::IcebergMultiFileList& list,
                  const duckdb::OpenFileInfo& file, duckdb::idx_t position,
                  search::FileManifestEntry& entry) {
  entry.size = file.extended_info->file_size.GetIndex();
  entry.partition_constants =
    list.GetScanPlanner().GetPartitionConstants(position);
}

}  // namespace

void FillFileIdentity(duckdb::ClientContext& context,
                      const duckdb::OpenFileInfo& file,
                      search::FileManifestEntry& entry) {
  duckdb::CacheValidationInfo version;
  if (const auto& listed = file.extended_info) {
    version = duckdb::ExternalFileCacheUtil::GetValidationInfo(*listed);
    version.observed_at.value =
      ConnectionContext::Get(context).Transaction().Start().value;
  }
  const bool cache_may_answer =
    duckdb::CachingFileSystem::ShouldCacheFile(file.path) &&
    duckdb::ExternalFileCacheUtil::GetCacheValidationMode(file, context) !=
      duckdb::CacheValidationMode::VALIDATE_ALL;
  if (cache_may_answer ||
      !duckdb::CacheValidation::HasValidationMetadata(version)) {
    version = duckdb::CachingFileSystem::Get(context)
                .OpenFile(context, file, duckdb::FileFlags::FILE_FLAGS_READ)
                ->GetValidationInfo();
  }
  entry.etag = std::move(version.version_tag);
  entry.mtime_micros = version.last_modified.value;
  if (version.file_size.IsValid()) {
    entry.size = version.file_size.GetIndex();
  }
  entry.observed_micros = version.observed_at.value;
}

void FillFileTail(duckdb::ClientContext& context, const ViewFastPath& source,
                  search::FileManifestEntry& entry) {
  if (!entry.size || !source.FilesCanGrow() ||
      duckdb::FileSystem::IsRemoteFile(entry.path)) {
    return;
  }
  const auto file = duckdb::FileSystem::GetFileSystem(context).OpenFile(
    entry.path, duckdb::FileFlags::FILE_FLAGS_READ);
  entry.tail = duckdb::ExternalFileCacheUtil::TailChecksum(*file, *entry.size);
}

irs::TrackedVector<duckdb::OpenFileInfo> ListSourceFiles(
  const duckdb::MultiFileList& list) {
  // Files() drives the lazy expansion; GetAllFiles returns only the
  // already-expanded prefix (a fresh iceberg bind stops at two files).
  irs::TrackedVector<duckdb::OpenFileInfo> files;
  for (const auto& file : list.Files()) {
    files.push_back(file);
  }
  return files;
}

int64_t SnapshotOf(const duckdb::MultiFileList& list) {
  const auto* iceberg =
    dynamic_cast<const duckdb::IcebergMultiFileList*>(&list);
  if (!iceberg) {
    return 0;
  }
  const auto& snapshot = iceberg->GetScanPlanner().GetSnapshot().snapshot;
  return snapshot ? snapshot->snapshot_id.value_or(0) : 0;
}

search::IcebergTableColumns TableColumnsOf(
  const duckdb::MultiFileBindData& bind) {
  search::IcebergTableColumns table{
    .columns = bind.reader_bind.schema,
    .name_mappings =
      dynamic_cast<const duckdb::IcebergMultiFileList&>(*bind.file_list)
        .GetScanPlanner()
        .GetMetadata()
        .mappings,
  };
  for (size_t i = 0; i != table.columns.size(); ++i) {
    table.columns[i].name = bind.names[i];
  }
  return table;
}

std::shared_ptr<const search::FileManifest> CaptureManifest(
  duckdb::ClientContext& context, const ViewFastPath& source,
  const duckdb::MultiFileBindData& bind) {
  const auto* table =
    dynamic_cast<const duckdb::IcebergMultiFileList*>(bind.file_list.get());
  auto files = ListSourceFiles(*bind.file_list);
  auto manifest = std::make_shared<search::FileManifest>();
  if (table) {
    manifest->version = SnapshotOf(*table);
    manifest->table = TableColumnsOf(bind);
  }
  manifest->entries.reserve(files.size());
  for (size_t i = 0; i != files.size(); ++i) {
    auto& entry = manifest->entries[i];
    entry.file_id = i;
    entry.path = files[i].path;
    if (table) {
      FillDataFile(*table, files[i], i, entry);
    } else {
      FillFileIdentity(context, files[i], entry);
      FillFileTail(context, source, entry);
    }
  }
  return manifest;
}

bool SnapshotIsAncestor(const duckdb::IcebergMultiFileList& list,
                        int64_t snapshot_id) {
  const auto& planner = list.GetScanPlanner();
  const auto& snapshots = planner.GetMetadata().snapshots;
  auto snapshot = planner.GetSnapshot().snapshot;
  while (snapshot) {
    if (snapshot->snapshot_id == snapshot_id) {
      return true;
    }
    if (!snapshot->parent_snapshot_id) {
      return false;
    }
    const auto it = snapshots.find(*snapshot->parent_snapshot_id);
    snapshot = it == snapshots.end() ? nullptr : &it->second;
  }
  return false;
}

namespace {

// The stored snapshot's sequence number, resolved from the CURRENT table
// metadata (the ancestry gate already guarantees the snapshot is there;
// 0 -- diff everything -- when it is not).
uint64_t SequenceNumberOf(const duckdb::IcebergMultiFileList& list,
                          int64_t snapshot_id) {
  const auto& snapshots = list.GetScanPlanner().GetMetadata().snapshots;
  const auto it = snapshots.find(snapshot_id);
  return it == snapshots.end()
           ? 0
           : static_cast<uint64_t>(it->second.sequence_number.value_or(0));
}

}  // namespace

IcebergObserve::IcebergObserve(duckdb::IcebergMultiFileList& list,
                               const duckdb::MultiFileBindData& bind,
                               int64_t stored_version)
  : _list{list},
    _bind{&bind},
    _sequence_number{SequenceNumberOf(list, stored_version)} {}

namespace {

void ExtractMaskRows(duckdb::IcebergMultiFileList& list,
                     const duckdb::IcebergFileScanTask& task,
                     IcebergObserve::DeleteMask& mask) {
  list.ProcessDeletes(task);
  auto data = list.GetExistingPositionalDeleteData(task.original_file_path);
  if (data) {
    // A DV replaces its predecessor wholesale, and the manifest keeps no
    // copy of what was applied: remove the WHOLE current row set. Rows the
    // index already dropped match nothing -- pure re-pay, never wrong.
    mask.rows = {data, data->invalid_rows.get()};
  }
}

}  // namespace

void IcebergObserve::Fill(const duckdb::OpenFileInfo& file,
                          search::FileManifestEntry& live) const {
  FillDataFile(_list, file, live.file_id, live);
}

bool IcebergObserve::IsAdded(
  const duckdb::IcebergFileScanTask& task) const noexcept {
  return task.sequence_number && IsNew(task.sequence_number);
}

bool IcebergObserve::Same(const search::FileManifestEntry&,
                          const search::FileManifestEntry& live) const {
  const auto task = _list.GetScanPlanner().GetScanTask(live.file_id);
  return task && !IsAdded(*task) &&
         absl::c_none_of(task->delete_files, [&](const auto& file) {
           return IsNew(file.sequence_number);
         });
}

bool IcebergObserve::TryMask(size_t listing_idx,
                             const search::FileManifestEntry& entry,
                             const search::FileManifestEntry& live) {
  const auto task = _list.GetScanPlanner().GetScanTask(listing_idx);
  if (!task || IsAdded(*task)) {
    return false;
  }
  bool positional_new = false;
  bool equality_new = false;
  for (const auto& file : task->delete_files) {
    if (!IsNew(file.sequence_number)) {
      continue;
    }
    if (file.content ==
        duckdb::IcebergManifestEntryContentType::EQUALITY_DELETES) {
      equality_new = true;
    } else {
      positional_new = true;
    }
  }
  DeleteMask mask{.file_id = entry.file_id};
  if (positional_new) {
    ExtractMaskRows(_list, *task, mask);
  }
  if (equality_new) {
    eq_covered.push_back({live, entry.file_id, listing_idx});
  }
  if (mask.rows) {
    del_masks.push_back(std::move(mask));
  }
  return true;
}

const std::vector<duckdb::MultiFileColumnDefinition>&
IcebergObserve::GlobalColumns() const {
  return GlobalScanColumns(*_bind);
}

}  // namespace sdb::connector
