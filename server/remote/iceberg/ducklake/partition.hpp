#pragma once

#include "iresearch/utils/constants.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"
#include "server/remote/iceberg/ducklake/snapshot.hpp"
#include "server/remote/iceberg/ducklake/metadata_serializer.hpp"
#include "server/remote/iceberg/ducklake/partition_column.hpp"

namespace duckdb {

namespace iceberg {

namespace ducklake {

struct DuckLakePartition {
public:
	DuckLakePartition(const IcebergPartitionSpec &partition);

public:
	std::string FinalizeEntry(int64_t table_id, DuckLakeMetadataSerializer &serializer,
	                     const std::map<timestamp_t, DuckLakeSnapshot> &snapshots);

public:
	//! The id is assigned after we've processed all tables
	optional_idx partition_id;
	std::vector<DuckLakePartitionColumn> columns;

	timestamp_t start_snapshot;
	bool has_end = false;
	timestamp_t end_snapshot;
};

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
