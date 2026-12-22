#pragma once

#include "server/remote/iceberg/planning/scan_info.hpp"
#include "server/remote/iceberg/options.hpp"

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
	optional_ptr<const IcebergTransactionData> transaction_data;
};

} // namespace duckdb
