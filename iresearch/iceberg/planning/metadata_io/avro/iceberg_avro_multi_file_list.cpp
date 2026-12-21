#include "iresearch/iceberg/planning/metadata_io/avro/iceberg_avro_multi_file_list.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {

IcebergAvroScanInfo::IcebergAvroScanInfo(AvroScanInfoType type, const IcebergTableMetadata &metadata,
                                         const IcebergSnapshotScanInfo &snapshot_info)
    : type(type), metadata(metadata), snapshot_info(snapshot_info) {
}
IcebergAvroScanInfo::~IcebergAvroScanInfo() {
}

IcebergManifestListScanInfo::IcebergManifestListScanInfo(const IcebergTableMetadata &metadata,
                                                         const IcebergSnapshotScanInfo &snapshot_info,
                                                         std::vector<IcebergManifestListEntry> &result)
    : IcebergAvroScanInfo(TYPE, metadata, snapshot_info), result(result) {
}
IcebergManifestListScanInfo::~IcebergManifestListScanInfo() {
}

IcebergManifestFileScanInfo::IcebergManifestFileScanInfo(
    const IcebergTableMetadata &metadata, const IcebergSnapshotScanInfo &snapshot_info,
    std::vector<IcebergManifestListEntry> &manifest_files, const IcebergOptions &options, FileSystem &fs,
    const std::string &iceberg_path, optional_ptr<ManifestEntryReadState> read_state, std::vector<idx_t> manifest_indexes_p)
    : IcebergAvroScanInfo(TYPE, metadata, snapshot_info), manifest_files(manifest_files), options(options), fs(fs),
      iceberg_path(iceberg_path), read_state(read_state) {
	if (manifest_indexes_p.empty()) {
		manifest_indexes_p.reserve(manifest_files.size());
		for (idx_t manifest_idx = 0; manifest_idx < manifest_files.size(); manifest_idx++) {
			manifest_indexes_p.push_back(manifest_idx);
		}
	}
	manifest_indexes = std::move(manifest_indexes_p);
	manifest_locks.reserve(manifest_files.size());
	for (idx_t manifest_idx = 0; manifest_idx < manifest_files.size(); manifest_idx++) {
		manifest_locks.push_back(std::make_unique<absl::Mutex>());
	}
	irs::containers::NodeHashSet<int32_t> partition_spec_ids;
	for (auto manifest_idx : manifest_indexes) {
		if (manifest_idx >= manifest_files.size()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Manifest selection index ", manifest_idx, " is out of bounds"));
		}
		auto &manifest_list_entry = manifest_files[manifest_idx];
		auto &manifest = manifest_list_entry.file;
		partition_spec_ids.insert(manifest.partition_spec_id);
	}
	//! The schema of a manifest is affected by the 'partition_spec_id' of the 'manifest_file',
	//! because the 'partition' struct has a field for every partition field in that partition spec.

	//! Since we are now reading *all* manifests in one reader, we have to merge these schemas,
	//! and to do that we create a map of all relevant partition fields
	partition_field_id_to_type = IcebergDataFile::GetFieldIdToTypeMapping(snapshot_info, metadata, partition_spec_ids);
}

IcebergManifestFileScanInfo::~IcebergManifestFileScanInfo() {
}

idx_t IcebergManifestFileScanInfo::GetManifestIndex(idx_t scan_index) const {
	if (scan_index >= manifest_indexes.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Manifest scan index ", scan_index, " is out of bounds"));
	}
	return manifest_indexes[scan_index];
}

absl::Mutex &IcebergManifestFileScanInfo::GetManifestLock(idx_t manifest_index) {
	if (manifest_index >= manifest_locks.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Manifest lock index ", manifest_index, " is out of bounds"));
	}
	return *manifest_locks[manifest_index];
}

IcebergAvroMultiFileList::IcebergAvroMultiFileList(std::shared_ptr<IcebergAvroScanInfo> info, std::vector<OpenFileInfo> paths)
    : SimpleMultiFileList(std::move(paths)), info(info) {
}
IcebergAvroMultiFileList::~IcebergAvroMultiFileList() {
}

} // namespace duckdb
