#include "iresearch/iceberg/function/ducklake/ducklake_snapshot.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

namespace iceberg {

namespace ducklake {

DuckLakeSnapshot::DuckLakeSnapshot(timestamp_t timestamp) : snapshot_time(timestamp) {
}

std::string DuckLakeSnapshot::FinalizeEntry(DuckLakeMetadataSerializer &serializer) {
	//! Set these, so we can use these to create the correct ids for the catalog/file entries added by this snapshot
	base_schema_version = serializer.schema_version;
	base_catalog_id = serializer.next_catalog_id;
	base_file_id = serializer.next_file_id;

	//! Update the serializer to point to the next id starts
	serializer.schema_version += !!catalog_changes;
	serializer.next_catalog_id += catalog_additions;
	serializer.next_file_id += files_added;

	int64_t snapshot_id = serializer.snapshot_id++;
	this->snapshot_id = snapshot_id;

	int64_t schema_version = serializer.schema_version;
	int64_t next_catalog_id = serializer.next_catalog_id;
	int64_t next_file_id = serializer.next_file_id;

	return absl::StrCat("\n\t\tINSERT INTO {METADATA_CATALOG}.ducklake_snapshot VALUES\n\t\t\t(\n",
	                    "\t\t\t\t", snapshot_id, ",\t-- snapshot_id\n",
	                    "\t\t\t\t'", Timestamp::ToString(snapshot_time), "', -- snapshot_time\n",
	                    "\t\t\t\t", schema_version, ",\t-- schema_version\n",
	                    "\t\t\t\t", next_catalog_id, ",\t-- next_catalog_id\n",
	                    "\t\t\t\t", next_file_id, "\t-- next_file_id\n",
	                    "\t\t\t);\n\t");
}

int64_t DuckLakeSnapshot::AddSchema(const std::string &schema_name) {
	created_schema.insert(schema_name);
	catalog_changes++;
	return catalog_additions++;
}

int64_t DuckLakeSnapshot::AddTable(const std::string &table_uuid) {
	created_table.insert(table_uuid);
	catalog_changes++;
	return catalog_additions++;
}

int64_t DuckLakeSnapshot::AddDataFile(const std::string &table_uuid) {
	inserted_into_table.insert(table_uuid);
	return files_added++;
}

void DuckLakeSnapshot::DeleteDataFile(const std::string &table_uuid) {
	deleted_from_table.insert(table_uuid);
}

int64_t DuckLakeSnapshot::AddDeleteFile(const std::string &table_uuid) {
	deleted_from_table.insert(table_uuid);
	return files_added++;
}

void DuckLakeSnapshot::AlterTable(const std::string &table_uuid) {
	catalog_changes++;
	altered_table.insert(table_uuid);
}

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
