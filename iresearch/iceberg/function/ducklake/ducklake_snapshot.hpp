#pragma once

#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_metadata_serializer.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/common/optional_idx.hpp"

namespace duckdb {

namespace iceberg {

namespace ducklake {

struct DuckLakeSnapshot {
public:
	DuckLakeSnapshot(timestamp_t timestamp);

public:
	std::string FinalizeEntry(DuckLakeMetadataSerializer &serializer);

public:
	int64_t AddSchema(const std::string &schema_name);
	int64_t AddTable(const std::string &table_uuid);
	int64_t AddDataFile(const std::string &table_uuid);
	void DeleteDataFile(const std::string &table_uuid);
	int64_t AddDeleteFile(const std::string &table_uuid);
	void AlterTable(const std::string &table_uuid);

public:
	//! The snapshot id is assigned after we've processed all tables
	optional_idx snapshot_id;
	timestamp_t snapshot_time;

public:
	//! table_uuid set
	irs::containers::NodeHashSet<std::string> created_table;
	irs::containers::NodeHashSet<std::string> inserted_into_table;
	irs::containers::NodeHashSet<std::string> deleted_from_table;
	irs::containers::NodeHashSet<std::string> dropped_table;
	irs::containers::NodeHashSet<std::string> altered_table;

	//! schema name set
	irs::containers::NodeHashSet<std::string> created_schema;
	irs::containers::NodeHashSet<std::string> dropped_schema;

public:
	//! schemas/tables/views changed
	idx_t catalog_changes = 0;
	//! schemas/tables/views added
	idx_t catalog_additions = 0;
	//! data or delete files added
	idx_t files_added = 0;

	//! These are populated after FinalizeEntry has been called
	int64_t base_schema_version;
	int64_t base_catalog_id;
	int64_t base_file_id;
};

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
