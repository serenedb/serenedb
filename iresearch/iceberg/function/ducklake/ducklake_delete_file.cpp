#include "iresearch/iceberg/function/ducklake/ducklake_delete_file.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_utils.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

namespace iceberg {

namespace ducklake {

DuckLakeDeleteFile::DuckLakeDeleteFile(const IcebergManifestEntry &manifest_entry, const std::string &table_name) {
	auto &data_file = manifest_entry.data_file;
	path = data_file.file_path;
	record_count = data_file.record_count;
	file_size_bytes = data_file.file_size_in_bytes;

	file_format = absl::AsciiStrToLower(data_file.file_format);
	if (file_format == "parquet") {
		//! Find lower and upper bounds for the 'file_path' of the position delete file
		auto lower_bound_it = data_file.lower_bounds.find(2147483546);
		auto upper_bound_it = data_file.upper_bounds.find(2147483546);
		if (lower_bound_it == data_file.lower_bounds.end() || upper_bound_it == data_file.upper_bounds.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
			                ERR_MSG("No lower/upper bounds are available for the Position Delete File for table ",
			                        table_name, ", this is required for export to DuckLake"));
		}

		auto &lower_bound = lower_bound_it->second;
		auto &upper_bound = upper_bound_it->second;

		if (lower_bound.IsNull() || upper_bound.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
			                ERR_MSG("Lower and Upper bounds for a Position Delete File can not be NULL!"));
		}

		if (lower_bound != upper_bound) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("For a Position Delete File to be eligible for conversion to DuckLake, it can only "
			                        "reference a single data file"));
		}
		data_file_path = lower_bound.GetValue<std::string>();
	} else if (file_format == "puffin") {
		if (!data_file.content_offset) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED), ERR_MSG("Puffin delete file is missing 'content_offset'"));
		}
		if (!data_file.content_size_in_bytes) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
			                ERR_MSG("Puffin delete file is missing 'content_size_in_bytes'"));
		}
		if (!data_file.referenced_data_file) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
			                ERR_MSG("Puffin delete file is missing 'referenced_data_file'"));
		}
		auto content_offset = *data_file.content_offset;
		auto content_size_in_bytes = *data_file.content_size_in_bytes;
		if (content_offset != 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Only deletion vectors that start at offset 0 can be converted to DuckLake currently"));
		}
		if (content_size_in_bytes != data_file.file_size_in_bytes) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Only deletion vectors that have 'content_size_in_bytes' equal to "
			                        "'file_size_in_bytes' can be converted to DuckLake currently"));
		}
		data_file_path = *data_file.referenced_data_file;
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't convert Iceberg table (name: ", table_name,
		                        ") to DuckLake, as it contains a delete files with file_format '", file_format, "'"));
	}
}

std::string DuckLakeDeleteFile::FinalizeEntry(int64_t table_id, std::vector<DuckLakeDataFile> &all_data_files,
                                         const std::map<timestamp_t, DuckLakeSnapshot> &snapshots) {
	auto &snapshot = snapshots.at(start_snapshot);
	int64_t delete_file_id = snapshot.base_file_id + file_id_offset;
	this->delete_file_id = delete_file_id;

	auto snapshot_ids = DuckLakeUtils::GetSnapshots(start_snapshot, has_end, end_snapshot, snapshots);

	auto &data_file = all_data_files[referenced_data_file];
	int64_t data_file_id = data_file.data_file_id.GetIndex();

	return absl::StrCat("\n\t\tINSERT INTO {METADATA_CATALOG}.ducklake_delete_file VALUES (\n",
	                    "\t\t\t", delete_file_id, ", -- delete_file_id\n",
	                    "\t\t\t", table_id, ", -- table_id\n",
	                    "\t\t\t", snapshot_ids.first, ", -- begin_snapshot\n",
	                    "\t\t\t", snapshot_ids.second, ", -- end_snapshot\n",
	                    "\t\t\t", data_file_id, ", -- data_file_id\n",
	                    "\t\t\t'", path, "', -- path\n",
	                    "\t\t\tfalse, -- path_is_relative\n",
	                    "\t\t\t'", file_format, "', -- format\n",
	                    "\t\t\t", record_count, ", -- delete_count\n",
	                    "\t\t\t", file_size_bytes, ", -- file_size_bytes\n",
	                    "\t\t\tNULL, -- footer_size\n",
	                    "\t\t\tNULL, -- encryption_key\n",
	                    "\t\t\tNULL -- partial_max\n",
	                    "\t\t);\n\t");
}

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
