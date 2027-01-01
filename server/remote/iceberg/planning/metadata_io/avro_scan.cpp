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

#include "server/remote/iceberg/planning/metadata_io/avro_scan.hpp"

#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_list.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_reader.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_list_reader.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"

namespace duckdb {

AvroScan::AvroScan(std::string path, ClientContext& context_p,
                   std::shared_ptr<IcebergAvroScanInfo> scan_info_p)
  : context(context_p),
    scan_info(std::move(scan_info_p)),
    files(context, "read_avro",
          scan_info->type == AvroScanInfoType::MANIFEST_LIST
            ? "IcebergManifestList"
            : "IcebergManifest",
          Value(std::move(path)), scan_info,
          IcebergAvroMultiFileReader::CreateInstance) {
  column_ids = irs::Indexes<column_t>(files.types.size());

  TableFunctionInitInput input(files.bind_data.get(), column_ids,
                               std::vector<idx_t>(), nullptr);
  global_state = files.function.init_global(context, input);
}

std::unique_ptr<AvroScan> AvroScan::ScanManifest(
  const IcebergSnapshotScanInfo& snapshot_info,
  std::vector<IcebergManifestListEntry>& manifest_files,
  const IcebergOptions& options, const std::string& iceberg_path,
  const IcebergTableMetadata& metadata, ClientContext& context,
  optional_ptr<ManifestEntryReadState> read_state,
  std::vector<idx_t> manifest_indexes) {
  D_ASSERT(!manifest_files.empty());
  auto avro_scan_info = std::make_shared<IcebergManifestFileScanInfo>(
    metadata, snapshot_info, manifest_files, options, iceberg_path, read_state,
    std::move(manifest_indexes));
  return std::make_unique<AvroScan>("placeholder", context,
                                    std::move(avro_scan_info));
}

std::unique_ptr<AvroScan> AvroScan::ScanManifestList(
  const IcebergSnapshotScanInfo& snapshot_info,
  const IcebergTableMetadata& metadata, ClientContext& context,
  std::string path, std::vector<IcebergManifestListEntry>& result) {
  auto avro_scan_info = std::make_shared<IcebergManifestListScanInfo>(
    metadata, snapshot_info, result);
  return std::make_unique<AvroScan>(std::move(path), context,
                                    std::move(avro_scan_info));
}

void AvroScan::ReadAll() const {
  AvroScanReader reader(*this);
  while (!reader.Finished()) {
    reader.Read();
  }
}

void AvroScanReader::Initialize() {
  const auto& files = _scan.files;
  ThreadContext thread_context(_scan.context);
  ExecutionContext execution_context(_scan.context, thread_context, nullptr);
  TableFunctionInitInput input(files.bind_data.get(), _scan.column_ids,
                               std::vector<idx_t>(), nullptr);
  _local_state = files.function.init_local(execution_context, input,
                                           _scan.global_state.get());

  _chunk.Initialize(_scan.context, files.types, STANDARD_VECTOR_SIZE);
  _initialized = true;
}

void AvroScanReader::Read() {
  if (_finished) {
    return;
  }
  if (!_initialized) {
    Initialize();
  }
  const auto& files = _scan.files;
  TableFunctionInput function_input(files.bind_data.get(), _local_state.get(),
                                    _scan.global_state.get());
  _chunk.Reset();
  files.function.function(_scan.context, function_input, _chunk);
  if (_chunk.size() == 0) {
    _finished = true;
  }
  auto& scan_info = *_scan.scan_info;
  if (scan_info.type == AvroScanInfoType::MANIFEST_FILE) {
    AddEntries(downCast<IcebergManifestFileScanInfo>(scan_info));
  } else {
    manifest_list::ReadChunk(
      _chunk, scan_info.metadata.iceberg_version,
      downCast<IcebergManifestListScanInfo>(scan_info).result);
  }
}

void AvroScanReader::AddEntries(IcebergManifestFileScanInfo& scan_info) {
  const auto* job = downCast<MultiFileLocalState>(*_local_state).job.get();
  if (_batch.IsValid() &&
      (_finished || _batch.GetIndex() != job->batch_index)) {
    scan_info.FinishBatch(_batch.GetIndex());
  }
  if (_finished) {
    return;
  }
  _batch = job->batch_index;

  const auto manifest_index =
    scan_info.GetManifestIndex(job->reader->file_list_idx.GetIndex());
  const auto& manifest = scan_info.manifest_files[manifest_index];
  //! InitializeReader publishes this immutable value under the per-manifest
  //! lock before this reader can produce chunks.
  D_ASSERT(manifest.manifest_metadata);
  const auto& manifest_metadata = *manifest.manifest_metadata;
  const auto spec_id = manifest_metadata.partition_spec_id;
  const auto partition_spec = scan_info.metadata.FindPartitionSpecById(spec_id);
  if (!partition_spec) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Manifest file '", manifest.file.manifest_path,
              "' key-value metadata references partition-spec-id: ", spec_id,
              ", but no spec with that ID exists in the metadata"));
  }
  IcebergManifestReaderInput input(manifest_metadata, *partition_spec,
                                   scan_info.metadata.iceberg_version);
  std::vector<IcebergManifestEntry> entries;
  manifest_file::ReadChunk(_chunk, scan_info.partition_field_id_to_type, input,
                           entries);
  scan_info.AddEntries(job->batch_index, manifest_index, std::move(entries));
}

}  // namespace duckdb
