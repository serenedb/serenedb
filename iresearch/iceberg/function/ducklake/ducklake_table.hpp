#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/types/timestamp.hpp"

#include "iresearch/iceberg/function/ducklake/ducklake_delete_file.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_data_file.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_column.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_snapshot.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_partition.hpp"

namespace duckdb {

namespace iceberg {

namespace ducklake {

struct DuckLakeSchema;

struct DuckLakeTable {
public:
	DuckLakeTable(const std::string &table_uuid, const std::string &table_name);

public:
	irs::containers::NodeHashMap<int64_t, std::reference_wrapper<DuckLakeColumn>> GetColumnsAtSnapshot(DuckLakeSnapshot &snapshot);

public:
	//! ----- Column Updates -----

	//! Used for both ALTER and ADD
	void AddColumnVersion(DuckLakeColumn &new_column, DuckLakeSnapshot &begin_snapshot);
	void DropColumnVersion(int64_t column_id, DuckLakeSnapshot &end_snapshot);

public:
	//! ----- Partition Updates -----

	DuckLakePartition &AddPartition(std::unique_ptr<DuckLakePartition> new_partition, DuckLakeSnapshot &begin_snapshot);

public:
	//! ----- Data File Updates -----

	void AddDataFile(DuckLakeDataFile &data_file, DuckLakeSnapshot &begin_snapshot);
	void DeleteDataFile(const std::string &data_file_path, DuckLakeSnapshot &end_snapshot);

public:
	//! ----- Delete File Updates -----

	void AddDeleteFile(DuckLakeDeleteFile &delete_file, DuckLakeSnapshot &begin_snapshot);
	void DeleteDeleteFile(const std::string &delete_file_path, DuckLakeSnapshot &end_snapshot);

public:
	std::string FinalizeEntry(int64_t schema_id, const std::map<timestamp_t, DuckLakeSnapshot> &snapshots);

public:
	std::string table_uuid;
	//! FIXME: we don't support renames of tables, but then again, I don't think we can
	std::string table_name;
	std::string schema_name;

	bool has_snapshot = false;
	timestamp_t start_snapshot;

	//! The table id is assigned after we've processed all tables
	optional_idx table_id;
	idx_t catalog_id_offset = DConstants::INVALID_INDEX;

	std::vector<DuckLakeColumn> all_columns;
	irs::containers::NodeHashMap<int64_t, idx_t> current_columns;

	std::vector<std::unique_ptr<DuckLakePartition>> all_partitions;
	optional_ptr<DuckLakePartition> current_partition;

	std::vector<DuckLakeDataFile> all_data_files;
	irs::containers::NodeHashMap<std::string, idx_t> current_data_files;

	std::vector<DuckLakeDeleteFile> all_delete_files;
	irs::containers::NodeHashMap<std::string, idx_t> current_delete_files;

	//! Keep track of which data files are referenced by active delete files
	irs::containers::NodeHashSet<std::string> referenced_data_files;
};

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
