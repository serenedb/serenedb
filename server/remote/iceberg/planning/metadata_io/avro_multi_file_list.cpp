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

#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_list.hpp"

#include <absl/algorithm/container.h>

#include <iterator>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"

namespace duckdb {

IcebergAvroScanInfo::IcebergAvroScanInfo(
  AvroScanInfoType type, const IcebergTableMetadata& metadata,
  const IcebergSnapshotScanInfo& snapshot_info)
  : type(type), metadata(metadata), snapshot_info(snapshot_info) {}
IcebergAvroScanInfo::~IcebergAvroScanInfo() = default;

IcebergManifestListScanInfo::IcebergManifestListScanInfo(
  const IcebergTableMetadata& metadata,
  const IcebergSnapshotScanInfo& snapshot_info,
  std::vector<IcebergManifestListEntry>& result)
  : IcebergAvroScanInfo(TYPE, metadata, snapshot_info), result(result) {}
IcebergManifestListScanInfo::~IcebergManifestListScanInfo() = default;

IcebergManifestFileScanInfo::IcebergManifestFileScanInfo(
  const IcebergTableMetadata& metadata,
  const IcebergSnapshotScanInfo& snapshot_info,
  std::vector<IcebergManifestListEntry>& manifest_files,
  const IcebergOptions& options, const std::string& iceberg_path,
  optional_ptr<ManifestEntryReadState> read_state,
  std::vector<idx_t> manifest_indexes_p)
  : IcebergAvroScanInfo(TYPE, metadata, snapshot_info),
    manifest_files(manifest_files),
    options(options),
    iceberg_path(iceberg_path),
    read_state(read_state) {
  if (manifest_indexes_p.empty()) {
    manifest_indexes_p.reserve(manifest_files.size());
    for (idx_t manifest_idx = 0; manifest_idx < manifest_files.size();
         manifest_idx++) {
      manifest_indexes_p.push_back(manifest_idx);
    }
  }
  manifest_indexes = std::move(manifest_indexes_p);
  manifest_locks.reserve(manifest_files.size());
  for (idx_t manifest_idx = 0; manifest_idx < manifest_files.size();
       manifest_idx++) {
    manifest_locks.push_back(std::make_unique<absl::Mutex>());
  }
  irs::containers::FlatHashSet<int32_t> partition_spec_ids;
  for (auto manifest_idx : manifest_indexes) {
    if (manifest_idx >= manifest_files.size()) {
      throw InternalException("Manifest selection index %llu is out of bounds",
                              manifest_idx);
    }
    auto& manifest_list_entry = manifest_files[manifest_idx];
    auto& manifest = manifest_list_entry.file;
    partition_spec_ids.insert(manifest.partition_spec_id);
    in_order |= read_state && manifest.first_row_id;
  }
  //! The schema of a manifest is affected by the 'partition_spec_id' of the
  //! 'manifest_file', because the 'partition' struct has a field for every
  //! partition field in that partition spec.

  //! Since we are now reading *all* manifests in one reader, we have to merge
  //! these schemas, and to do that we create a map of all relevant partition
  //! fields
  partition_field_id_to_type = IcebergDataFile::GetFieldIdToTypeMapping(
    snapshot_info, metadata, partition_spec_ids);
}

IcebergManifestFileScanInfo::~IcebergManifestFileScanInfo() = default;

idx_t IcebergManifestFileScanInfo::GetManifestIndex(idx_t scan_index) const {
  if (scan_index >= manifest_indexes.size()) {
    throw InternalException("Manifest scan index %llu is out of bounds",
                            scan_index);
  }
  return manifest_indexes[scan_index];
}

absl::Mutex& IcebergManifestFileScanInfo::GetManifestLock(
  idx_t manifest_index) {
  if (manifest_index >= manifest_locks.size()) {
    throw InternalException("Manifest lock index %llu is out of bounds",
                            manifest_index);
  }
  return *manifest_locks[manifest_index];
}

void IcebergManifestFileScanInfo::PublishEntries(
  idx_t manifest_index, std::vector<IcebergManifestEntry>& entries) {
  if (entries.empty()) {
    return;
  }
  auto& manifest_file = manifest_files[manifest_index];
  absl::MutexLock manifest_guard(GetManifestLock(manifest_index));
  auto& manifest_entries = manifest_file.GetOrCreateManifestEntries();
  const idx_t start_index = manifest_entries.size();
  if (read_state) {
    //! Streaming consumers retain references into this vector after
    //! publication. LoadManifestList reserves the exact manifest-list file
    //! count before it enables this path, so exceeding the reserved
    //! capacity means the advertised count was wrong; appending would
    //! invalidate those references.
    if (entries.size() > manifest_entries.capacity() - start_index) {
      throw InvalidConfigurationException(
        "Manifest '%s' contains more entries than its manifest-list counts",
        manifest_file.file.manifest_path);
    }
  }
  irs::containers::ReserveMore(manifest_entries, entries.size());
  absl::c_move(entries, std::back_inserter(manifest_entries));
  if (read_state) {
    read_state->PushBatch(ManifestReadBatch(manifest_index, start_index,
                                            manifest_entries.size(),
                                            manifest_entries.data()));
  }
}

void IcebergManifestFileScanInfo::AddEntries(
  idx_t batch_index, idx_t manifest_index,
  std::vector<IcebergManifestEntry> entries) {
  if (!in_order) {
    PublishEntries(manifest_index, entries);
    return;
  }
  absl::MutexLock guard(batch_lock);
  if (batch_index == next_batch_index) {
    PublishEntries(manifest_index, entries);
    return;
  }
  auto& pending = pending_batches[batch_index];
  pending.manifest_index = manifest_index;
  irs::containers::ReserveMore(pending.entries, entries.size());
  absl::c_move(entries, std::back_inserter(pending.entries));
}

void IcebergManifestFileScanInfo::FinishBatch(idx_t batch_index) {
  if (!in_order) {
    return;
  }
  absl::MutexLock guard(batch_lock);
  pending_batches[batch_index].finished = true;
  for (auto pending = pending_batches.begin();
       pending != pending_batches.end() && pending->first == next_batch_index;
       pending = pending_batches.erase(pending)) {
    PublishEntries(pending->second.manifest_index, pending->second.entries);
    if (!pending->second.finished) {
      pending->second.entries.clear();
      return;
    }
    next_batch_index++;
  }
}

void IcebergManifestFileScanInfo::FlushBatches() {
  absl::MutexLock guard(batch_lock);
  for (auto& [batch_index, pending] : pending_batches) {
    PublishEntries(pending.manifest_index, pending.entries);
    next_batch_index = batch_index + 1;
  }
  pending_batches.clear();
}

IcebergAvroMultiFileList::IcebergAvroMultiFileList(
  std::shared_ptr<IcebergAvroScanInfo> info, std::vector<OpenFileInfo> paths)
  : SimpleMultiFileList(std::move(paths)), info(info) {}
IcebergAvroMultiFileList::~IcebergAvroMultiFileList() = default;

}  // namespace duckdb
