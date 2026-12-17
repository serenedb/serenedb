#include "iresearch/iceberg/function/ducklake/ducklake_data_file.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_utils.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

namespace iceberg {

namespace ducklake {

DuckLakeDataFile::DuckLakeDataFile(const IcebergManifestEntry &manifest_entry_p, DuckLakePartition &partition,
                                   const std::string &table_name)
    : manifest_entry(manifest_entry_p), partition(partition) {
	auto &data_file = manifest_entry.data_file;
	path = data_file.file_path;
	if (!absl::EqualsIgnoreCase(data_file.file_format, "parquet")) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't convert Iceberg table (name: ", table_name,
		                        ") to DuckLake, because it contains a data file with file_format '",
		                        data_file.file_format, "'"));
	}
	record_count = data_file.record_count;
	file_size_bytes = data_file.file_size_in_bytes;
}

std::string DuckLakeDataFile::FinalizeEntry(int64_t table_id, const std::map<timestamp_t, DuckLakeSnapshot> &snapshots) {
	//! NOTE: partitions have to be finalized before data files
	D_ASSERT(partition.partition_id.IsValid());
	auto &snapshot = snapshots.at(start_snapshot);
	int64_t data_file_id = snapshot.base_file_id + file_id_offset;
	this->data_file_id = data_file_id;

	auto snapshot_ids = DuckLakeUtils::GetSnapshots(start_snapshot, has_end, end_snapshot, snapshots);
	int64_t partition_id = partition.partition_id.GetIndex();

	return absl::StrCat("\n\t\tINSERT INTO {METADATA_CATALOG}.ducklake_data_file VALUES(\n",
	                    "\t\t\t", data_file_id, ", -- data_file_id\n",
	                    "\t\t\t", table_id, ", -- table_id\n",
	                    "\t\t\t", snapshot_ids.first, ", -- begin_snapshot\n",
	                    "\t\t\t", snapshot_ids.second, ", -- end_snapshot\n",
	                    "\t\t\tNULL, -- file_order\n",
	                    "\t\t\t'", path, "', -- path\n",
	                    "\t\t\tFalse, -- path_is_relative\n",
	                    "\t\t\t'parquet', -- file_format\n",
	                    "\t\t\t", record_count, ", -- record_count\n",
	                    "\t\t\t", file_size_bytes, ", -- file_size_bytes\n",
	                    "\t\t\tNULL, -- footer_size\n",
	                    "\t\t\tNULL, -- row_id_start\n",
	                    "\t\t\t", partition_id, ", -- partition_id\n",
	                    "\t\t\tNULL, -- encryption_key\n",
	                    "\t\t\tNULL, -- mapping_id\n",
	                    "\t\t\tNULL -- partial_max\n",
	                    "\t\t);\n\t");
}

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
