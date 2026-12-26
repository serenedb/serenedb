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

#include "iresearch/iceberg/planning/metadata_io/avro/avro_scan.hpp"

#include "iresearch/iceberg/planning/metadata_io/avro/iceberg_avro_multi_file_list.hpp"
#include "iresearch/iceberg/planning/metadata_io/avro/iceberg_avro_multi_file_reader.hpp"

namespace duckdb {

AvroScan::AvroScan(const std::string &path, ClientContext &context_p, std::shared_ptr<IcebergAvroScanInfo> scan_info_p)
    : context(context_p), scan_info(std::move(scan_info_p)),
      files(context, "read_avro",
            scan_info->type == AvroScanInfoType::MANIFEST_LIST ? "IcebergManifestList" : "IcebergManifest", Value(path),
            scan_info, IcebergAvroMultiFileReader::CreateInstance) {
	column_ids.reserve(files.types.size());
	for (idx_t i = 0; i < files.types.size(); i++) {
		column_ids.push_back(i);
	}

	TableFunctionInitInput input(files.bind_data.get(), column_ids, std::vector<idx_t>(), nullptr);
	global_state = files.function.init_global(context, input);
}

std::unique_ptr<AvroScan> AvroScan::ScanManifest(const IcebergSnapshotScanInfo &snapshot_info,
                                            std::vector<IcebergManifestListEntry> &manifest_files,
                                            const IcebergOptions &options, const std::string &iceberg_path,
                                            const IcebergTableMetadata &metadata, ClientContext &context,
                                            optional_ptr<ManifestEntryReadState> read_state,
                                            std::vector<idx_t> manifest_indexes) {
	D_ASSERT(!manifest_files.empty());
	auto avro_scan_info = std::make_shared<IcebergManifestFileScanInfo>(
	    metadata, snapshot_info, manifest_files, options, iceberg_path, read_state, std::move(manifest_indexes));
	return std::make_unique<AvroScan>("placeholder", context, std::move(avro_scan_info));
}

std::unique_ptr<AvroScan> AvroScan::ScanManifestList(const IcebergSnapshotScanInfo &snapshot_info,
                                                const IcebergTableMetadata &metadata, ClientContext &context,
                                                const std::string &path, std::vector<IcebergManifestListEntry> &result) {
	auto avro_scan_info = std::make_shared<IcebergManifestListScanInfo>(metadata, snapshot_info, result);
	return std::make_unique<AvroScan>(path, context, std::move(avro_scan_info));
}

void AvroScan::InitializeChunk(DataChunk &chunk) const {
	chunk.Initialize(context, files.types, STANDARD_VECTOR_SIZE);
}

const std::vector<column_t> &AvroScan::GetColumnIds() const {
	return column_ids;
}

idx_t AvroScan::IcebergVersion() const {
	return scan_info->IcebergVersion();
}

} // namespace duckdb
