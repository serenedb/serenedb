#pragma once

#include <string>
#include "iresearch/common/optional_ptr.hpp"

#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp"
#include "iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "iresearch/iceberg/planning/snapshot/iceberg_snapshot_scan_info.hpp"

namespace duckdb {

struct IcebergTransactionData;

//! Used when we are not scanning from a REST Catalog
struct IcebergScanTemporaryData {
	explicit IcebergScanTemporaryData(IcebergTableMetadata metadata) : metadata(std::move(metadata)) {
	}
	IcebergTableMetadata metadata;
};

struct IcebergScanInfo : public TableFunctionInfo {
public:
	IcebergScanInfo(const std::string &metadata_path, const IcebergTableMetadata &metadata,
	                IcebergSnapshotScanInfo snapshot_info, const IcebergTableSchema &schema)
	    : metadata_path(metadata_path), metadata(metadata), snapshot_info(snapshot_info), schema(schema) {
	}
	IcebergScanInfo(const std::string &metadata_path, std::unique_ptr<IcebergScanTemporaryData> owned_temp_data_p,
	                IcebergSnapshotScanInfo snapshot_info, const IcebergTableSchema &schema)
	    : metadata_path(metadata_path), owned_temp_data(std::move(owned_temp_data_p)),
	      metadata(owned_temp_data->metadata), snapshot_info(snapshot_info), schema(schema) {
	}

public:
	std::string metadata_path;
	std::unique_ptr<IcebergScanTemporaryData> owned_temp_data;
	const IcebergTableMetadata &metadata;
	optional_ptr<IcebergTransactionData> transaction_data;

	IcebergSnapshotScanInfo snapshot_info;
	const IcebergTableSchema &schema;
};

} // namespace duckdb
