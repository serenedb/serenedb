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

#include <ranges>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"

namespace duckdb {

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
  std::vector<const IcebergPartitionSpec*> partition_specs;
  for (auto manifest_idx : manifest_indexes) {
    if (manifest_idx >= manifest_files.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Manifest selection index ", manifest_idx,
                              " is out of bounds"));
    }
    auto& manifest_list_entry = manifest_files[manifest_idx];
    auto& manifest = manifest_list_entry.file;
    if (partition_spec_ids.insert(manifest.partition_spec_id).second) {
      partition_specs.push_back(&manifest.GetPartitionSpec(metadata));
    }
    in_order |= read_state && manifest.first_row_id;
  }
  //! The schema of a manifest is affected by the 'partition_spec_id' of the
  //! 'manifest_file', because the 'partition' struct has a field for every
  //! partition field in that partition spec.

  //! Since we are now reading *all* manifests in one reader, we have to merge
  //! these schemas, and to do that we create a map of all relevant partition
  //! fields
  partition_field_id_to_type = IcebergDataFile::GetFieldIdToTypeMapping(
    snapshot_info, metadata, partition_specs);
}

idx_t IcebergManifestFileScanInfo::GetManifestIndex(idx_t scan_index) const {
  if (scan_index >= manifest_indexes.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Manifest scan index ", scan_index, " is out of bounds"));
  }
  return manifest_indexes[scan_index];
}

absl::Mutex& IcebergManifestFileScanInfo::GetManifestLock(
  idx_t manifest_index) {
  if (manifest_index >= manifest_locks.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Manifest lock index ", manifest_index, " is out of bounds"));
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Manifest '", manifest_file.file.manifest_path,
                "' contains more entries than its manifest-list counts"));
    }
  }
  manifest_entries.append_range(std::views::as_rvalue(entries));
  entries.clear();
  if (read_state) {
    read_state->PushBatch(ManifestReadBatch(manifest_index, start_index,
                                            manifest_entries.size(),
                                            manifest_entries.data()));
  }
}

auto IcebergManifestFileScanInfo::BatchAt(idx_t batch_index) -> Batch& {
  SDB_ASSERT(batch_index >= first_batch_index);
  const auto place = batch_index - first_batch_index;
  if (place >= batches.size()) {
    batches.resize(place + 1);
  }
  return batches[place];
}

void IcebergManifestFileScanInfo::AddEntries(
  idx_t batch_index, idx_t manifest_index,
  std::vector<IcebergManifestEntry> entries) {
  if (!in_order) {
    PublishEntries(manifest_index, entries);
    return;
  }
  absl::MutexLock guard(batch_lock);
  auto& batch = BatchAt(batch_index);
  batch.manifest_index = manifest_index;
  if (batch_index == first_batch_index) {
    PublishEntries(manifest_index, entries);
  } else {
    batch.entries.append_range(std::views::as_rvalue(entries));
  }
}

void IcebergManifestFileScanInfo::FinishBatch(idx_t batch_index) {
  if (!in_order) {
    return;
  }
  absl::MutexLock guard(batch_lock);
  BatchAt(batch_index).finished = true;
  while (!batches.empty() && batches.front().finished) {
    batches.pop_front();
    first_batch_index++;
    if (!batches.empty()) {
      auto& first = batches.front();
      PublishEntries(first.manifest_index, first.entries);
    }
  }
}

void IcebergManifestFileScanInfo::FlushBatches() {
  absl::MutexLock guard(batch_lock);
  for (auto& batch : batches) {
    PublishEntries(batch.manifest_index, batch.entries);
  }
  first_batch_index += batches.size();
  batches.clear();
}

}  // namespace duckdb
