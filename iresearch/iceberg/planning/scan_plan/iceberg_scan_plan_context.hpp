#pragma once

#include "iresearch/iceberg/planning/snapshot/iceberg_scan_info.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"

namespace duckdb {

struct IcebergDeleteFileReference {
	idx_t manifest_idx;
	idx_t entry_idx;
};

struct IcebergScanPlanContext {
	ClientContext &context;
	FileSystem &fs;
	const std::string &path;
	const IcebergOptions &options;
	const IcebergSnapshotScanInfo &snapshot;
	const IcebergTableMetadata &metadata;
	const IcebergTableSchema &schema;
	const sdb::remote::IcebergChange *change;
	size_t snapshots;
};

} // namespace duckdb
